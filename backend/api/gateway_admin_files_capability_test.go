package api

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/bejix/upstream-ops/backend/gateway"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func TestProbeGatewayGroupFilesCapabilitiesRoute(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openTestDB(t)
	groups := storage.NewGatewayGroups(db)
	group := &storage.GatewayGroup{Name: "files-probe-api", Status: storage.GatewayGroupStatusActive}
	if err := groups.Create(group); err != nil {
		t.Fatal(err)
	}
	svc := gateway.NewService(groups, storage.NewGatewayKeys(db), storage.NewGatewayRoutes(db), storage.NewGatewayUsageLogs(db), storage.NewModelPriceOverrides(db), storage.NewChannels(db), nil, nil, nil)
	r := gin.New()
	registerGatewayAdmin(r.Group("/api"), &Deps{DB: db, Gateway: svc})
	req := httptest.NewRequest(http.MethodPost, "/api/gateway/groups/"+strconv.Itoa(int(group.ID))+"/files-capabilities/probe", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"items"`) {
		t.Fatalf("probe route status=%d body=%s", rec.Code, rec.Body.String())
	}
}
