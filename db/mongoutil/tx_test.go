package mongoutil

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestMongoTxInitDetectsTransactionSupport(t *testing.T) {
	tests := []struct {
		name   string
		fields []bson.E
		wantTx bool
	}{
		{
			name: "standalone",
		},
		{
			name:   "replica set",
			fields: []bson.E{{Key: "setName", Value: "rs0"}},
			wantTx: true,
		},
		{
			name:   "mongos",
			fields: []bson.E{{Key: "msg", Value: "isdbgrid"}},
			wantTx: true,
		},
		{
			name:   "unrelated msg",
			fields: []bson.E{{Key: "msg", Value: "other"}},
		},
	}

	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	defer mt.Close()

	for _, tt := range tests {
		mt.Run(tt.name, func(mt *mtest.T) {
			mt.AddMockResponses(mtest.CreateSuccessResponse(tt.fields...))

			mongoTx := mongoTx{client: mt.Client}
			require.NoError(mt, mongoTx.init(context.Background()))
			if tt.wantTx {
				require.NotNil(mt, mongoTx.tx)
			} else {
				require.Nil(mt, mongoTx.tx)
			}
		})
	}
}
