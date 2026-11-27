package mongodb

import (
	"context"
	"log"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	// MempoolPinsSweepCursorKey persists the sweep position in sync_lastid_log
	// so a restarted indexer resumes the pass instead of rescanning.
	MempoolPinsSweepCursorKey = "mempool_pins_sweep_lastid"
	// mempoolPinsSweepBatchSize pins are examined per batch; each batch does one
	// indexed $in probe against pins and at most batchSize delete operations.
	mempoolPinsSweepBatchSize = 5000
	// mempoolPinsSweepMaxBatches bounds one sweep tick so a large backlog is
	// reclaimed gradually instead of in one long write burst.
	mempoolPinsSweepMaxBatches = 10
	// mempoolPinsSweepDeleteChunk keeps each BulkWrite at the same 1000-op size
	// used by the per-block mempool cleanup helpers.
	mempoolPinsSweepDeleteChunk = 1000
	// mempoolPinsStaleAge is how long a pin may sit in mempoolpins without being
	// confirmed before the sweep drops it. It matches the default mempool expiry
	// of Bitcoin-derived nodes (336h): a tx that has not mined by then is no
	// longer in any mempool. The per-block cleanup never sees such pins, because
	// it only looks at the txids that did mine in a block.
	mempoolPinsStaleAge = 14 * 24 * time.Hour
)

// SweepConfirmedMempoolPins reclaims mempoolpins in two ways: it deletes pins
// whose id already exists in the confirmed pins collection, and it drops pins
// older than mempoolPinsStaleAge whether or not they were ever confirmed. The
// per-block cleanup only removes ids it sees in GetBlockTxHash(height), so a pin
// delivered by zmq after its confirming height was already cleaned (slow mempool
// propagation, wallet rebroadcasts) stays in mempoolpins forever, and so does a
// pin whose tx left the mempool without mining (replaced, evicted, node restart).
// The sweep walks mempoolpins in _id order with a persisted cursor, examines up
// to mempoolPinsSweepMaxBatches batches per call, and resets the cursor after a
// full pass so pins confirmed later get caught by the next pass. Returns the
// number of deleted pins and whether the pass completed.
func (mg *Mongodb) SweepConfirmedMempoolPins() (deleted int64, completed bool) {
	for i := 0; i < mempoolPinsSweepMaxBatches; i++ {
		removed, lastID, found, err := mg.sweepConfirmedMempoolPinsBatch()
		if err != nil {
			log.Printf("SweepConfirmedMempoolPins batch fail: %v", err)
			return deleted, false
		}
		deleted += removed
		if !found {
			// Full pass done. Start over next tick: pins confirmed after this
			// pass examined them need a later pass to be removed.
			if err := UpdateSyncLastIdLog(MempoolPinsSweepCursorKey, primitive.NilObjectID); err != nil {
				log.Printf("SweepConfirmedMempoolPins reset cursor fail: %v", err)
			}
			return deleted, true
		}
		if err := UpdateSyncLastIdLog(MempoolPinsSweepCursorKey, lastID); err != nil {
			log.Printf("SweepConfirmedMempoolPins advance cursor fail: %v", err)
			return deleted, false
		}
	}
	return deleted, false
}

func (mg *Mongodb) sweepConfirmedMempoolPinsBatch() (removed int64, lastID primitive.ObjectID, found bool, err error) {
	cursorID, err := GetSyncLastId(MempoolPinsSweepCursorKey)
	if err != nil {
		return
	}
	filter := bson.M{}
	if !cursorID.IsZero() {
		filter = bson.M{"_id": bson.M{"$gt": cursorID}}
	}
	findOptions := options.Find().
		SetSort(bson.D{{Key: "_id", Value: 1}}).
		SetLimit(int64(mempoolPinsSweepBatchSize)).
		SetProjection(bson.M{"id": 1})
	result, err := mongoClient.Collection(MempoolPinsCollection).Find(context.TODO(), filter, findOptions)
	if err != nil {
		return
	}
	var refs []*mempoolPinRef
	err = result.All(context.TODO(), &refs)
	if err != nil {
		return
	}
	if len(refs) == 0 {
		return 0, primitive.NilObjectID, false, nil
	}
	fresh, stale := splitStaleMempoolPinRefs(refs, time.Now().Add(-mempoolPinsStaleAge))
	if len(stale) > 0 {
		staleIDs := make([]primitive.ObjectID, 0, len(stale))
		for _, ref := range stale {
			staleIDs = append(staleIDs, ref.MogoID)
		}
		n, err := deleteMempoolPinsByObjectIDs(staleIDs)
		if err != nil {
			return removed, refs[len(refs)-1].MogoID, true, err
		}
		removed += n
	}
	if len(fresh) > 0 {
		pinIds := make([]string, 0, len(fresh))
		for _, ref := range fresh {
			pinIds = append(pinIds, ref.Id)
		}
		confirmedIds, err := mg.findConfirmedPinIds(pinIds)
		if err != nil {
			return removed, refs[len(refs)-1].MogoID, true, err
		}
		if len(confirmedIds) > 0 {
			n, err := deleteMempoolPinsByIds(confirmedIds)
			if err != nil {
				return removed, refs[len(refs)-1].MogoID, true, err
			}
			removed += n
		}
	}
	return removed, refs[len(refs)-1].MogoID, true, nil
}

type mempoolPinRef struct {
	MogoID primitive.ObjectID `bson:"_id"`
	Id     string             `bson:"id"`
}

// splitStaleMempoolPinRefs partitions refs at cutoff, the insert time after
// which a pin counts as fresh. Both slices keep the _id order of refs.
func splitStaleMempoolPinRefs(refs []*mempoolPinRef, cutoff time.Time) (fresh, stale []*mempoolPinRef) {
	for _, ref := range refs {
		if ref.MogoID.Timestamp().Before(cutoff) {
			stale = append(stale, ref)
		} else {
			fresh = append(fresh, ref)
		}
	}
	return
}

// findConfirmedPinIds returns the subset of pinIds that exist in the confirmed
// pins collection.
func (mg *Mongodb) findConfirmedPinIds(pinIds []string) (confirmedIds []string, err error) {
	filter := bson.M{"id": bson.M{"$in": pinIds}}
	findOptions := options.Find().SetProjection(bson.M{"id": 1})
	result, err := mongoClient.Collection(PinsCollection).Find(context.TODO(), filter, findOptions)
	if err != nil {
		return
	}
	type pinRef struct {
		Id string `bson:"id"`
	}
	var refs []*pinRef
	err = result.All(context.TODO(), &refs)
	if err != nil {
		return
	}
	for _, ref := range refs {
		confirmedIds = append(confirmedIds, ref.Id)
	}
	return
}

func deleteMempoolPinsByIds(pinIds []string) (deleted int64, err error) {
	for _, chunk := range chunkStrings(pinIds, mempoolPinsSweepDeleteChunk) {
		var operations []mongo.WriteModel
		for _, id := range chunk {
			operations = append(operations, mongo.NewDeleteOneModel().SetFilter(bson.M{"id": id}))
		}
		bulkWriteOptions := options.BulkWrite().SetOrdered(false)
		result, err := mongoClient.Collection(MempoolPinsCollection).BulkWrite(context.Background(), operations, bulkWriteOptions)
		if err != nil {
			log.Printf("deleteMempoolPinsByIds fail %v", err)
			continue
		}
		deleted += result.DeletedCount
	}
	return
}

// deleteMempoolPinsByObjectIDs removes exactly the documents with these _ids, so
// a stale document goes even when a fresh duplicate of the same pin id exists.
func deleteMempoolPinsByObjectIDs(ids []primitive.ObjectID) (deleted int64, err error) {
	for i := 0; i < len(ids); i += mempoolPinsSweepDeleteChunk {
		end := i + mempoolPinsSweepDeleteChunk
		if end > len(ids) {
			end = len(ids)
		}
		var operations []mongo.WriteModel
		for _, id := range ids[i:end] {
			operations = append(operations, mongo.NewDeleteOneModel().SetFilter(bson.M{"_id": id}))
		}
		bulkWriteOptions := options.BulkWrite().SetOrdered(false)
		result, err := mongoClient.Collection(MempoolPinsCollection).BulkWrite(context.Background(), operations, bulkWriteOptions)
		if err != nil {
			log.Printf("deleteMempoolPinsByObjectIDs fail %v", err)
			continue
		}
		deleted += result.DeletedCount
	}
	return
}

func chunkStrings(items []string, size int) (chunks [][]string) {
	if size <= 0 {
		return [][]string{items}
	}
	for start := 0; start < len(items); start += size {
		end := start + size
		if end > len(items) {
			end = len(items)
		}
		chunks = append(chunks, items[start:end])
	}
	return
}

// RunMempoolPinsSweep runs SweepConfirmedMempoolPins on a ticker. Each tick
// examines up to mempoolPinsSweepMaxBatches*mempoolPinsSweepBatchSize pins, so
// a full backlog pass completes across several ticks without blocking the sync
// loops.
func RunMempoolPinsSweep(interval time.Duration) {
	mg := &Mongodb{}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for range ticker.C {
		deleted, completed := mg.SweepConfirmedMempoolPins()
		if deleted > 0 || completed {
			log.Printf("mempool pins sweep deleted=%d completed=%v", deleted, completed)
		}
	}
}
