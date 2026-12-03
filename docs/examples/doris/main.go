package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/jiangxt2/unified-query/go/v2"
	"github.com/jiangxt2/unified-query/go/v2/metadatafactory"
)

func inspectEvents() error {
	port, err := strconv.Atoi(os.Getenv("DORIS_PORT"))
	if err != nil {
		return fmt.Errorf("DORIS_PORT must be an integer")
	}
	const catalog = "doris"
	database := os.Getenv("DORIS_DATABASE")
	resolver, err := metadatafactory.NewResolver(unifiedquery.MetadataResolverConfig{
		Mode: unifiedquery.DirectOnly,
		Direct: &unifiedquery.DirectMetadataConfig{
			Catalog:  catalog,
			Engine:   unifiedquery.EngineDoris,
			Host:     os.Getenv("DORIS_HOST"),
			Port:     port,
			Username: os.Getenv("DORIS_USERNAME"),
			Password: os.Getenv("DORIS_PASSWORD"),
			Database: database,
		},
	})
	if err != nil {
		return err
	}
	defer resolver.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	result, err := resolver.ListColumns(ctx, catalog, database, "events")
	if err != nil {
		return err
	}
	for _, column := range result.Data {
		fmt.Printf("%s %s\n", column.Name, column.DataType)
	}
	return nil
}

func main() {
	if err := inspectEvents(); err != nil {
		log.Fatal(err)
	}
}
