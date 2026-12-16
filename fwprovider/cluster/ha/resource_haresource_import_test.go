/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package ha

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/tfsdk"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/hashicorp/terraform-plugin-go/tftypes"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
	haresources "github.com/bpg/terraform-provider-proxmox/proxmox/cluster/ha/resources"
)

// TestHAResourceImport runs what `terraform import` runs, ImportState and then Read, and verifies that the import of
// a HA resource the cluster does not have ends with no resource and no error (Terraform then reports "Cannot import
// non-existent remote object"), that an existing one is imported whole, and that a read failing for another reason
// still fails the import.
func TestHAResourceImport(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		status    int
		body      string
		wantError bool
		wantState string
	}{
		{
			name:   "a missing resource is dropped",
			status: http.StatusInternalServerError,
			body:   `{"data":null,"message":"no such resource 'vm:100'\n"}`,
		},
		{
			name:      "an existing resource is imported whole",
			status:    http.StatusOK,
			body:      `{"data":{"sid":"vm:100","type":"vm","state":"started","max_restart":2}}`,
			wantState: "started",
		},
		{
			name:      "a read that fails otherwise fails the import",
			status:    http.StatusInternalServerError,
			body:      `{"data":null,"message":"cfs-lock 'domain-ha' error: got lock request timeout\n"}`,
			wantError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := &haResourceResource{client: &haresources.Client{Client: serveHA(t, tt.status, tt.body)}}
			ctx := t.Context()

			var schemaResp resource.SchemaResponse
			r.Schema(ctx, resource.SchemaRequest{}, &schemaResp)

			empty := tfsdk.State{Schema: schemaResp.Schema, Raw: tftypes.NewValue(schemaResp.Schema.Type().TerraformType(ctx), nil)}

			importResp := &resource.ImportStateResponse{State: empty}
			r.ImportState(ctx, resource.ImportStateRequest{ID: "vm:100"}, importResp)
			require.False(t, importResp.Diagnostics.HasError(), "%v", importResp.Diagnostics)

			readResp := &resource.ReadResponse{State: importResp.State}
			r.Read(ctx, resource.ReadRequest{State: importResp.State}, readResp)

			if tt.wantError {
				assert.True(t, readResp.Diagnostics.HasError())

				return
			}

			require.False(t, readResp.Diagnostics.HasError(), "%v", readResp.Diagnostics)

			if tt.wantState == "" {
				assert.True(t, readResp.State.Raw.IsNull(), "the read keeps a resource the cluster does not have")

				return
			}

			var got ResourceModel
			require.False(t, readResp.State.Get(ctx, &got).HasError())
			assert.Equal(t, types.StringValue("vm:100"), got.ResourceID)
			assert.Equal(t, types.StringValue(tt.wantState), got.State)
			assert.Equal(t, types.Int64Value(2), got.MaxRestart)
		})
	}
}

func serveHA(t *testing.T, status int, body string) api.Client {
	t.Helper()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api2/json/cluster/ha/resources/{sid}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, err := io.WriteString(w, body)
		assert.NoError(t, err)
	})

	server := httptest.NewTLSServer(mux)
	t.Cleanup(server.Close)

	conn, err := api.NewConnection(server.URL, true, "", nil)
	require.NoError(t, err)

	creds, err := api.NewCredentials("", "", "", "user@pve!token=test", "", "")
	require.NoError(t, err)

	client, err := api.NewClient(creds, conn)
	require.NoError(t, err)

	return client
}
