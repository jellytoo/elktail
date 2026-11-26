package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"sync"
	"time"

	"github.com/olivere/elastic/v7"
)

// Number of newest cached indices per prefix that are re-probed on each run.
const cacheRecheckCount = 2

var rolloverRegexp = regexp.MustCompile(`^(.*)-\d{6}$`)

type cachedRange struct {
	Min int64 `json:"min"` // unix ms
	Max int64 `json:"max"` // unix ms
}

type indexCache struct {
	mu      sync.Mutex
	path    string // "" disables persistence
	key     string
	all     map[string]map[string]cachedRange
	entries map[string]cachedRange
	stale   map[string]bool
	dirty   bool
}

func loadIndexCache(endpoint, timestampField string, existing []string) *indexCache {
	c := &indexCache{
		key:   endpoint + "|" + timestampField,
		all:   map[string]map[string]cachedRange{},
		stale: map[string]bool{},
	}
	if home, err := os.UserHomeDir(); err == nil {
		c.path = filepath.Join(home, ".elktail", "indexes.json")
		if data, err := os.ReadFile(c.path); err == nil {
			if err := json.Unmarshal(data, &c.all); err != nil {
				Info.Printf("Ignoring corrupt index cache %s: %s", c.path, err)
				c.all = map[string]map[string]cachedRange{}
			}
		}
	}
	c.entries = c.all[c.key]
	if c.entries == nil {
		c.entries = map[string]cachedRange{}
	}

	// prune deleted indices
	present := make(map[string]struct{}, len(existing))
	for _, idx := range existing {
		present[idx] = struct{}{}
	}
	groups := map[string][]string{}
	for idx := range c.entries {
		if _, ok := present[idx]; !ok {
			delete(c.entries, idx)
			c.dirty = true
			continue
		}
		if m := rolloverRegexp.FindStringSubmatch(idx); m != nil {
			groups[m[1]] = append(groups[m[1]], idx)
		}
	}

	// mark the newest cacheRecheckCount cached indices of each prefix as stale
	for prefix, names := range groups {
		sort.Sort(sort.Reverse(sort.StringSlice(names)))
		for i := 0; i < len(names) && i < cacheRecheckCount; i++ {
			c.stale[names[i]] = true
		}
		Trace.Printf("indexCache: prefix %s: %d cached, rechecking %d", prefix, len(names), min(len(names), cacheRecheckCount))
	}
	return c
}

func (c *indexCache) get(idx string) (time.Time, time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[idx]; ok && !c.stale[idx] {
		return time.UnixMilli(e.Min), time.UnixMilli(e.Max), true
	}
	return time.Time{}, time.Time{}, false
}

func (c *indexCache) put(idx string, minTs, maxTs time.Time) {
	if !rolloverRegexp.MatchString(idx) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	n := cachedRange{Min: minTs.UnixMilli(), Max: maxTs.UnixMilli()}
	if old, ok := c.entries[idx]; !ok || old != n {
		c.entries[idx] = n
		c.dirty = true
	}
	delete(c.stale, idx) // already refreshed this run
}

// timeRange returns the cached range, or probes the index and caches the result.
func (c *indexCache) timeRange(client *elastic.Client, idx, field string) (time.Time, time.Time, error) {
	if minTs, maxTs, ok := c.get(idx); ok {
		Trace.Printf("indexCache: hit %s", idx)
		return minTs, maxTs, nil
	}
	minTs, maxTs, err := indexTimeRange(client, idx, field)
	if err == nil {
		c.put(idx, minTs, maxTs)
	}
	return minTs, maxTs, err
}

func (c *indexCache) save() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.dirty || c.path == "" {
		return
	}
	c.all[c.key] = c.entries
	data, err := json.MarshalIndent(c.all, "", "  ")
	if err != nil {
		Info.Printf("indexCache: marshal failed: %s", err)
		return
	}
	if err := os.MkdirAll(filepath.Dir(c.path), 0700); err != nil {
		Info.Printf("indexCache: %s", err)
		return
	}
	tmp := c.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		Info.Printf("indexCache: %s", err)
		return
	}
	if err := os.Rename(tmp, c.path); err != nil {
		Info.Printf("indexCache: %s", err)
	}
}
