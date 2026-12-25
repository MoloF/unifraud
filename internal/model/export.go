package model

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"slices"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/store"
)

// The columns of an export after the ones of the features.
var exportColumns = []string{"label", "time", "key", "schema_hash"}

// ExportCSV writes the sample of a pipeline as a table with a header, the rows in
// the order of ReadSamples. The rows go out as they are read. After an error the
// table is cut short, and the caller must not pass it for a whole one.
func ExportCSV(ctx context.Context, s store.Store, p *Pipeline, to io.Writer) error {
	table := csv.NewWriter(to)
	line := slices.Concat(p.Features, exportColumns)
	if err := table.Write(line); err != nil {
		return fmt.Errorf("export the samples of pipeline %s: %w", p.Name, err)
	}
	_, err := ReadSamples(ctx, s, p, func(row *Row) error {
		line = line[:0]
		for _, value := range row.Vector {
			number, err := json.Marshal(value)
			if err != nil {
				return err
			}
			line = append(line, string(number))
		}
		label := ""
		if row.Labeled {
			label = labelText(row.Positive)
		}
		return table.Write(append(line, label, row.Time.Format(event.TimeLayout), row.Key, p.SchemaHash))
	})
	if err == nil {
		table.Flush()
		err = table.Error()
	}
	if err != nil {
		return fmt.Errorf("export the samples of pipeline %s: %w", p.Name, err)
	}
	return nil
}

func labelText(positive bool) string {
	if positive {
		return "1"
	}
	return "0"
}

// ExportJSONL writes the sample of a pipeline as lines of JSON, an object for every
// row. The fields go in the order of the columns of ExportCSV; label is null for a
// row nothing is known about. The rest is as in ExportCSV.
func ExportJSONL(ctx context.Context, s store.Store, p *Pipeline, to io.Writer) error {
	out := bufio.NewWriter(to)
	// The names are written once for all the rows.
	var names [][]byte
	for _, name := range slices.Concat(p.Features, exportColumns) {
		encoded, err := store.EncodeJSON(name)
		if err != nil {
			return fmt.Errorf("export the samples of pipeline %s: %w", p.Name, err)
		}
		names = append(names, encoded)
	}
	var line []byte
	_, err := ReadSamples(ctx, s, p, func(row *Row) error {
		values := make([]any, 0, len(names))
		for _, value := range row.Vector {
			values = append(values, value)
		}
		var label any
		if row.Labeled {
			label = json.Number(labelText(row.Positive))
		}
		values = append(values, label, row.Time.Format(event.TimeLayout), row.Key, p.SchemaHash)
		line = line[:0]
		for i, value := range values {
			encoded, err := store.EncodeJSON(value)
			if err != nil {
				return err
			}
			separator := byte(',')
			if i == 0 {
				separator = '{'
			}
			line = append(line, separator)
			line = append(line, names[i]...)
			line = append(line, ':')
			line = append(line, encoded...)
		}
		line = append(line, "}\n"...)
		_, err := out.Write(line)
		return err
	})
	if err == nil {
		err = out.Flush()
	}
	if err != nil {
		return fmt.Errorf("export the samples of pipeline %s: %w", p.Name, err)
	}
	return nil
}
