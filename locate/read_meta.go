package locate

import (
	"context"
	"fmt"
	"io"

	"github.com/thanos-io/objstore"
	"google.golang.org/protobuf/proto"

	"github.com/thanos-io/thanos-parquet-gateway/proto/metapb"
	"github.com/thanos-io/thanos-parquet-gateway/schema"
)

func readMetaPB(ctx context.Context, bkt objstore.Bucket, id string) (schema.Meta, error) {
	path := schema.MetaFileNameForBlock(id)
	r, err := bkt.Get(ctx, path)
	if err != nil {
		return schema.Meta{}, fmt.Errorf("get %s: %w", path, err)
	}
	defer r.Close()

	data, err := io.ReadAll(r)
	if err != nil {
		return schema.Meta{}, fmt.Errorf("read %s: %w", path, err)
	}

	mp := &metapb.Metadata{}
	if err := proto.Unmarshal(data, mp); err != nil {
		return schema.Meta{}, fmt.Errorf("unmarshal %s: %w", path, err)
	}

	cols := make(map[string][]string, len(mp.GetColumnsForName()))
	for k, v := range mp.GetColumnsForName() {
		cols[k] = v.GetColumns()
	}

	return schema.Meta{
		Version:        int(mp.GetVersion()),
		Name:           id,
		Mint:           mp.GetMint(),
		Maxt:           mp.GetMaxt(),
		Shards:         mp.GetShards(),
		ColumnsForName: cols,
	}, nil
}
