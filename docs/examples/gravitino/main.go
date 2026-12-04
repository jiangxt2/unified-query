package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	unifiedquery "github.com/jiangxt2/unified-query/go/v2"
	"github.com/jiangxt2/unified-query/go/v2/metadatafactory"
)

func listColumns() error {
	config := unifiedquery.MetadataResolverConfig{
		Mode: unifiedquery.GravitinoOnly,
		Gravitino: &unifiedquery.GravitinoMetadataConfig{
			Connection: unifiedquery.GravitinoConfig{
				URI:      os.Getenv("GRAVITINO_URI"),
				Username: os.Getenv("GRAVITINO_USERNAME"),
				Password: os.Getenv("GRAVITINO_PASSWORD"),
			},
			Metalake: os.Getenv("GRAVITINO_METALAKE"),
		},
	}

	resolver, err := metadatafactory.NewResolver(config)
	if err != nil {
		return err
	}
	defer resolver.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	result, err := resolver.ListColumns(ctx, os.Getenv("GRAVITINO_CATALOG"),
		os.Getenv("GRAVITINO_SCHEMA"), os.Getenv("GRAVITINO_TABLE"))
	if err != nil {
		return err
	}

	fmt.Println(result.Source)
	for _, column := range result.Data {
		fmt.Println(column.Name)
	}
	return nil
}

func main() {
	if err := listColumns(); err != nil {
		log.Fatal(err)
	}
}
