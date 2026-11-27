package mongodb

import (
	"context"
	"fmt"
	"manindexer/common"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func protocolsInit(mongoClient *mongo.Database) {
	protocols := common.Config.Protocols
	if len(protocols) > 0 {
		for name, config := range protocols {
			for _, index := range config.Indexes {
				indexName := fmt.Sprintf("index_%s_%s", name, strings.Join(index.Fields, "_"))
				keys := bson.D{}
				for _, key := range index.Fields {
					keys = append(keys, bson.E{Key: key, Value: 1})
				}
				createIndexIfNotExists(mongoClient, strings.ToLower(name), indexName, keys, index.Unique)
			}
		}
	}
}

type indexSpec struct {
	Name   string
	Keys   bson.D
	Unique bool
}

func checkIndexExists(mongoClient *mongo.Database, collectionName, indexName string) (bool, error) {
	collection := mongoClient.Collection(collectionName)
	indexView := collection.Indexes()
	cursor, err := indexView.List(context.Background())
	if err != nil {
		return false, err
	}
	defer cursor.Close(context.Background())
	for cursor.Next(context.Background()) {
		var indexKey bson.M
		if err := cursor.Decode(&indexKey); err != nil {
			return false, err
		}
		if indexKey["name"] == indexName {
			return true, nil
		}
	}
	return false, nil
}
func createIndexIfNotExists(mongoClient *mongo.Database, collectionName, indexName string, keys bson.D, unique bool) error {
	exists, err := checkIndexExists(mongoClient, collectionName, indexName)
	if err != nil {
		return err
	}
	if !exists {
		collection := mongoClient.Collection(collectionName)
		indexModel := mongo.IndexModel{
			Keys:    keys,
			Options: options.Index().SetName(indexName).SetUnique(unique),
		}
		_, err := collection.Indexes().CreateOne(context.Background(), indexModel)
		if err != nil {
			return err
		}
		//fmt.Printf("Index %s created successfully\n", indexName)
	}
	return nil
}

// createIndexesIfNotExist creates every index that does not exist yet in one
// createIndexes command, so MongoDB scans the collection once for all of them
// instead of once per index.
func createIndexesIfNotExist(mongoClient *mongo.Database, collectionName string, specs []indexSpec) error {
	var models []mongo.IndexModel
	for _, spec := range specs {
		exists, err := checkIndexExists(mongoClient, collectionName, spec.Name)
		if err != nil {
			return err
		}
		if exists {
			continue
		}
		models = append(models, mongo.IndexModel{
			Keys:    spec.Keys,
			Options: options.Index().SetName(spec.Name).SetUnique(spec.Unique),
		})
	}
	if len(models) == 0 {
		return nil
	}
	_, err := mongoClient.Collection(collectionName).Indexes().CreateMany(context.Background(), models)
	return err
}

func syncLastIdLogIndexes() []indexSpec {
	return []indexSpec{{
		Name:   "key_1",
		Keys:   bson.D{{Key: "key", Value: 1}},
		Unique: true,
	}}
}
