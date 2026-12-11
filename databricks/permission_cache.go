package databricks

import (
	"context"
	"strconv"
	"time"

	"github.com/databricks/databricks-sdk-go/service/compute"
	"github.com/databricks/databricks-sdk-go/service/jobs"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// Permission results are memoized per (connection, object type, object id).
// The SDK Memoize wrapper provides:
//
//   - single-flight coalescing for concurrent hydrate calls that carry the
//     same resource (Steampipe invokes column hydrates concurrently and the
//     streamed row set may contain duplicate IDs), so the upstream permission
//     endpoint is hit at most once per distinct resource;
//   - a short-lived connection cache entry, so repeated queries within the
//     TTL also reuse the result;
//   - the bounded rate-limit retry / recognizable exhaustion error lives in
//     UpstreamClient.doJSON.
//
// The memoized function is invoked manually from the table's column hydrate
// (the SDK docs recommend Memoize for manually invoked cached functions rather
// than attaching a memoized func directly to a Column).

const permissionCacheTTL = 10 * time.Minute

// memoizedPermissionHydrate builds a resource-keyed memoized HydrateFunc for
// one permission object type. idOf extracts the stable resource ID from the
// hydrate item (list item or Get result).
func memoizedPermissionHydrate(objectType string, idOf func(interface{}) string) plugin.HydrateFunc {
	uncached := func(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
		id := idOf(h.Item)
		if id == "" {
			// No identifiable resource: nothing to fetch.
			return nil, nil
		}
		up, err := getUpstreamClient(ctx, d)
		if err != nil {
			plugin.Logger(ctx).Error("permission_hydrate.client_error", "object_type", objectType, "error", err)
			return nil, err
		}
		permission, err := up.GetPermissions(ctx, objectType, id)
		if err != nil {
			plugin.Logger(ctx).Error("permission_hydrate.api_error", "object_type", objectType, "id", id, "error", err)
			return nil, err
		}
		return permission, nil
	}

	return plugin.HydrateFunc(uncached).Memoize(func(c *plugin.MemoizeConfiguration) {
		c.Ttl = permissionCacheTTL
		c.GetCacheKeyFunc = func(_ context.Context, _ *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
			return "permissions:" + objectType + ":" + idOf(h.Item), nil
		}
	})
}

var getJobPermissionsMemoized = memoizedPermissionHydrate("jobs", func(item interface{}) string {
	switch v := item.(type) {
	case jobs.Job:
		return strconv.FormatInt(v.JobId, 10)
	case *jobs.Job:
		if v != nil {
			return strconv.FormatInt(v.JobId, 10)
		}
	case jobs.BaseJob:
		return strconv.FormatInt(v.JobId, 10)
	case *jobs.BaseJob:
		if v != nil {
			return strconv.FormatInt(v.JobId, 10)
		}
	}
	return ""
})

var getComputeClusterPermissionsMemoized = memoizedPermissionHydrate("clusters", func(item interface{}) string {
	switch v := item.(type) {
	case compute.ClusterDetails:
		return v.ClusterId
	case *compute.ClusterDetails:
		if v != nil {
			return v.ClusterId
		}
	}
	return ""
})

var getSQLWarehousePermissionsMemoized = memoizedPermissionHydrate("warehouses", func(item interface{}) string {
	return getWarehouseId(item)
})
