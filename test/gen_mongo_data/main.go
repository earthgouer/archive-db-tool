// Command gen_mongo_data 生成固定的 MongoDB 集成测试数据。
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func main() {
	uri := os.Getenv("MONGODB_URI")
	if uri == "" {
		uri = "mongodb://127.0.0.1:27018"
	}
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		log.Fatalf("连接失败: %v", err)
	}
	defer client.Disconnect(ctx)

	db := client.Database("appdb")
	coll := db.Collection("app_logs")
	if err := coll.Drop(ctx); err != nil {
		log.Fatalf("删除集合失败: %v", err)
	}

	months := []time.Time{
		time.Date(2024, 12, 1, 0, 0, 0, 0, loc),
		time.Date(2025, 1, 1, 0, 0, 0, 0, loc),
		time.Date(2025, 2, 1, 0, 0, 0, 0, loc),
	}
	const perMonth = 10000
	total := 0
	for _, start := range months {
		docs := make([]any, 0, 1000)
		flush := func() {
			if len(docs) == 0 {
				return
			}
			if _, err := coll.InsertMany(ctx, docs); err != nil {
				log.Fatalf("写入失败: %v", err)
			}
			docs = docs[:0]
		}
		for i := 0; i < perMonth; i++ {
			created := start.Add(time.Duration(i%28)*24*time.Hour + time.Duration(i%86400)*time.Second)
			amount, err := bson.ParseDecimal128(fmt.Sprintf("%d.%02d", 100+i%900, i%100))
			if err != nil {
				log.Fatal(err)
			}
			var note any
			if i%200 != 0 {
				note = fmt.Sprintf("note-%d", i)
			}
			doc := bson.D{
				{Key: "created_at", Value: created},
				{Key: "level", Value: []string{"info", "warn", "error"}[i%3]},
				{Key: "amount", Value: amount},
				{Key: "count", Value: int32(i % 1000)},
				{Key: "dur_ms", Value: int64(i)},
				{Key: "ok", Value: i%2 == 0},
				{Key: "meta", Value: bson.D{
					{Key: "ip", Value: fmt.Sprintf("10.0.%d.%d", i/256%256, i%256)},
					{Key: "ua", Value: "archive-test"},
				}},
				{Key: "tags", Value: bson.A{"t1", fmt.Sprintf("t%d", i%5)}},
				{Key: "note", Value: note},
				{Key: "payload", Value: bson.Binary{Subtype: 0, Data: []byte(fmt.Sprintf("payload-%d", i))}},
			}
			if i >= perMonth-100 {
				// 采样窗口外的未知字段，用于验证 _extras。
				doc = append(doc, bson.E{Key: "late_field", Value: fmt.Sprintf("late-%d", i)})
			}
			docs = append(docs, doc)
			total++
			if len(docs) == 1000 {
				flush()
			}
		}
		flush()
	}
	fmt.Printf("app_logs 文档数：%d\n", total)
}
