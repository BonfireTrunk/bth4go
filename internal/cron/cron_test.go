package cron_test

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/cron"
)

func mustParseInstant(t *testing.T, s string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatalf("parse instant %q: %v", s, err)
	}
	return ts.UTC()
}

func mustLoc(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Fatalf("load location %q: %v", name, err)
	}
	return loc
}

func mustNext(t *testing.T, expr, after string, loc *time.Location) time.Time {
	t.Helper()
	got, ok, err := cron.Next(expr, mustParseInstant(t, after), loc)
	if err != nil {
		t.Fatalf("Next(%q, %q) error: %v", expr, after, err)
	}
	if !ok {
		t.Fatalf("Next(%q, %q) returned no match", expr, after)
	}
	return got
}

func TestNextBasicAndZones(t *testing.T) {
	berlin := mustLoc(t, "Europe/Berlin")
	ny := mustLoc(t, "America/New_York")

	if got, want := mustNext(t, "*/5 * * * *", "2026-01-01T10:05:00Z", time.UTC), mustParseInstant(t, "2026-01-01T10:10:00Z"); !got.Equal(want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if got, want := mustNext(t, "*/5 * * * *", "2026-01-01T10:04:59Z", time.UTC), mustParseInstant(t, "2026-01-01T10:05:00Z"); !got.Equal(want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if got, want := mustNext(t, "30 8 * * *", "2026-01-01T00:00:00Z", nil), mustParseInstant(t, "2026-01-01T08:30:00Z"); !got.Equal(want) {
		t.Errorf("nil loc got %v, want %v", got, want)
	}
	if got, want := mustNext(t, "0 9 * * *", "2026-01-01T00:00:00Z", berlin), mustParseInstant(t, "2026-01-01T08:00:00Z"); !got.Equal(want) {
		t.Errorf("berlin winter got %v, want %v", got, want)
	}
	if got, want := mustNext(t, "0 9 * * *", "2026-07-01T00:00:00Z", berlin), mustParseInstant(t, "2026-07-01T07:00:00Z"); !got.Equal(want) {
		t.Errorf("berlin summer got %v, want %v", got, want)
	}
	if got, want := mustNext(t, "0 9 * * *", "2026-01-01T00:00:00Z", ny), mustParseInstant(t, "2026-01-01T14:00:00Z"); !got.Equal(want) {
		t.Errorf("ny winter got %v, want %v", got, want)
	}
	if got, want := mustNext(t, "0 0 1 jan *", "2026-02-01T00:00:00Z", time.UTC), mustParseInstant(t, "2027-01-01T00:00:00Z"); !got.Equal(want) {
		t.Errorf("jan got %v, want %v", got, want)
	}
	if got, want := mustNext(t, "0 12 * * mon", "2026-01-01T00:00:00Z", time.UTC), mustParseInstant(t, "2026-01-05T12:00:00Z"); !got.Equal(want) {
		t.Errorf("mon got %v, want %v", got, want)
	}
	if _, ok, err := cron.Next("0 0 30 2 *", mustParseInstant(t, "2026-01-01T00:00:00Z"), time.UTC); err != nil || ok {
		t.Errorf("feb 30 got ok=%v err=%v, want false nil", ok, err)
	}
}

func TestDSTGapsAndOverlaps(t *testing.T) {
	berlin := mustLoc(t, "Europe/Berlin")

	// Spring forward gap: 02:00..02:59 -> 03:00 (01:00Z)
	fire := mustNext(t, "30 2 * * *", "2026-03-28T12:00:00Z", berlin)
	if want := mustParseInstant(t, "2026-03-29T01:00:00Z"); !fire.Equal(want) {
		t.Fatalf("gap fire = %v, want %v", fire, want)
	}
	// Multiple matches in gap fire once together
	f1 := mustNext(t, "*/15 2 * * *", "2026-03-28T12:00:00Z", berlin)
	f2, ok, err := cron.Next("*/15 2 * * *", f1, berlin)
	if err != nil || !ok {
		t.Fatalf("f2 err=%v ok=%v", err, ok)
	}
	if !f1.Equal(mustParseInstant(t, "2026-03-29T01:00:00Z")) || !f2.Equal(mustParseInstant(t, "2026-03-30T00:00:00Z")) {
		t.Fatalf("gap multi = %v, %v", f1, f2)
	}

	// Fall-back overlap: fixed time fires once; wildcard minute/hour fires in both passes
	first := mustNext(t, "0 2 * * *", "2026-10-24T12:00:00Z", berlin)
	second, ok, err := cron.Next("0 2 * * *", first, berlin)
	if err != nil || !ok {
		t.Fatalf("second err=%v ok=%v", err, ok)
	}
	if first.In(berlin).Day() != 25 || second.In(berlin).Day() != 26 {
		t.Fatalf("fixed overlap days = %v, %v", first.In(berlin), second.In(berlin))
	}

	cur := mustParseInstant(t, "2026-10-24T23:30:00Z")
	wantHourly := []string{
		"2026-10-25T00:00:00Z",
		"2026-10-25T01:00:00Z",
		"2026-10-25T02:00:00Z",
		"2026-10-25T03:00:00Z",
	}
	for i, w := range wantHourly {
		cur, ok, err = cron.Next("0 * * * *", cur, berlin)
		if err != nil || !ok {
			t.Fatalf("hourly[%d] err=%v ok=%v", i, err, ok)
		}
		if !cur.Equal(mustParseInstant(t, w)) {
			t.Fatalf("hourly[%d] = %v, want %v", i, cur, w)
		}
	}
}

func TestValidationAndZones(t *testing.T) {
	if err := cron.Validate("*/5 0-6 1,15 * mon-fri"); err != nil {
		t.Fatalf("valid cron rejected: %v", err)
	}
	for _, bad := range []string{"", "  ", "* * * *", "0 0 0 * * *", "61 * * * *", "not a cron"} {
		err := cron.Validate(bad)
		if !errors.Is(err, btherr.ErrValidation) {
			t.Errorf("Validate(%q) err = %v, want ErrValidation", bad, err)
		}
	}
	loc, err := cron.Zone(nil)
	if err != nil || loc != time.UTC {
		t.Errorf("Zone(nil) = %v, %v", loc, err)
	}

	validZones := []struct {
		id         string
		wantCanon  string
		wantOffset int
	}{
		{"Z", "Z", 0},
		{"UTC", "UTC", 0},
		{"GMT", "GMT", 0},
		{"UT", "UT", 0},
		{"+05:30", "+05:30", 5*3600 + 30*60},
		{"-04", "-04:00", -4 * 3600},
		{"+0530", "+05:30", 5*3600 + 30*60},
		{"+05:30:15", "+05:30:15", 5*3600 + 30*60 + 15},
		{"+00:00", "Z", 0},
		{"UTC+2", "UTC+02:00", 2 * 3600},
		{"GMT-04:00", "GMT-04:00", -4 * 3600},
		{"UT+05:30", "UT+05:30", 5*3600 + 30*60},
		{"UTC+00:00", "UTC", 0},
		{"Asia/Kolkata", "Asia/Kolkata", 5*3600 + 30*60},
	}
	ref := time.Date(2026, 1, 15, 0, 0, 0, 0, time.UTC)
	for _, tc := range validZones {
		gotLoc, gotCanon, err := cron.ParseZone(tc.id)
		if err != nil {
			t.Errorf("ParseZone(%q) err = %v", tc.id, err)
			continue
		}
		if gotCanon != tc.wantCanon {
			t.Errorf("ParseZone(%q) canonical = %q, want %q", tc.id, gotCanon, tc.wantCanon)
		}
		_, off := ref.In(gotLoc).Zone()
		if off != tc.wantOffset {
			t.Errorf("ParseZone(%q) offset = %d, want %d", tc.id, off, tc.wantOffset)
		}
	}

	if _, err := cron.CanonicalZoneID(time.Local); !errors.Is(err, btherr.ErrValidation) {
		t.Errorf("CanonicalZoneID(time.Local) err = %v, want ErrValidation", err)
	}
	if _, err := cron.CanonicalZoneID(time.FixedZone("my-custom", 3600)); !errors.Is(err, btherr.ErrValidation) {
		t.Errorf("CanonicalZoneID(custom FixedZone) err = %v, want ErrValidation", err)
	}
	if id, err := cron.CanonicalZoneID(time.FixedZone("+05:30", 5*3600+30*60)); err != nil || id != "+05:30" {
		t.Errorf("CanonicalZoneID(+05:30) = (%q, %v), want (+05:30, nil)", id, err)
	}

	for _, badZone := range []string{"", "  ", "Local", "local", "Mars/Olympus", "+19:00", "+18:01", "-24:00", "UTC+99", "+5:30"} {
		z := badZone
		if _, err := cron.Zone(&z); !errors.Is(err, btherr.ErrValidation) {
			t.Errorf("Zone(%q) err = %v, want ErrValidation", badZone, err)
		}
	}
}

func TestCacheBoundedAndNormalized(t *testing.T) {
	after := mustParseInstant(t, "2026-01-01T00:00:00Z")
	before := cron.Cached()
	_, _, _ = cron.NextUTC("  0   5 * * * ", after)
	_, _, _ = cron.NextUTC("0 5 * * *", after)
	if got := cron.Cached(); got > before+1 {
		t.Errorf("normalized spacing added duplicate entries: before=%d after=%d", before, got)
	}
	for m := range 60 {
		for h := range 10 {
			_, _, _ = cron.NextUTC(fmt.Sprintf("%d %d * * *", m, h), after)
		}
	}
	if got := cron.Cached(); got > 256 {
		t.Errorf("cache size = %d, want <= 256", got)
	}
}

func TestExhaustiveDSTTransitionsAgainstPlainSearch(t *testing.T) {
	expressions := []string{
		"*/5 * * * *",
		"0 2 * * *",
		"30 2 * * *",
		"0 1 * * *",
		"30 1 * * *",
		"0 0 * * *",
		"59 23 31 * *",
		"0 0 29 2 *",
		"15 14 1 * *",
		"0 */2 * * *",
		"*/30 * * * *",
		"0 3 * * 1",
		"0 0 * * 0",
		"0 12 * * 1-5",
		"5,35 1-3 * * *",
		"0 0 1 1 *",
		"45 2 * * *",
		"0 2-3 * * *",
		"*/15 1-2 * * *",
		"30 0 * * *",
		"0 23 * * *",
		"10 0 * * *",
		"0 */6 * * *",
		"0 0,1,2,3 * * *",
		"*/20 * * * *",
	}
	zones := []string{
		"America/New_York",
		"Europe/London",
		"Europe/Berlin",
		"Australia/Lord_Howe",
		"Asia/Kolkata",
		"Pacific/Apia",
		"Pacific/Chatham",
		"America/Sao_Paulo",
		"Africa/Casablanca",
		"America/St_Johns",
		"Antarctica/Troll",
		"Asia/Tehran",
		"America/Havana",
		"Europe/Dublin",
		"Asia/Gaza",
		"America/Santiago",
	}

	var wrong []string
	compared := 0
	for _, id := range zones {
		loc, err := time.LoadLocation(id)
		if err != nil {
			t.Skipf("timezone %s unavailable on system: %v", id, err)
		}
		var starts []time.Time
		cur := mustParseInstant(t, "2010-06-01T00:00:00Z")
		for range 8 {
			_, end := cur.In(loc).ZoneBounds()
			if end.IsZero() {
				break
			}
			for mins := -720; mins <= 720; mins += 90 {
				starts = append(starts, end.Add(time.Duration(mins)*time.Minute))
			}
			starts = append(starts, end.Add(3*time.Second))
			cur = end
		}
		starts = append(starts, mustParseInstant(t, "2019-01-15T10:20:30Z"))

		for _, expr := range expressions {
			for _, start := range starts {
				compared++
				got, ok, err := cron.Next(expr, start, loc)
				if err != nil || !ok {
					t.Fatalf("Next(%q, %v, %s) err=%v ok=%v", expr, start, id, err, ok)
				}
				want := plainSearch(expr, start, loc)
				if !got.Equal(want) && len(wrong) < 10 {
					wrong = append(wrong, fmt.Sprintf("%s after %s in %s: got %s, want %s",
						expr, start.Format(time.RFC3339), id, got.Format(time.RFC3339), want.Format(time.RFC3339)))
				}
			}
		}
	}
	if len(wrong) > 0 {
		t.Fatalf("mismatches (%d checked):\n%s", compared, strings.Join(wrong, "\n"))
	}
	if compared < 20000 {
		t.Fatalf("expected > 20000 comparisons, ran %d", compared)
	}
}

func plainSearch(expr string, after time.Time, loc *time.Location) time.Time {
	f := strings.Fields(expr)
	minutes := parsePlainField(f[0], 0, 59)
	hours := parsePlainField(f[1], 0, 23)
	dom := parsePlainField(f[2], 1, 31)
	months := parsePlainField(f[3], 1, 12)
	dow := parsePlainField(f[4], 0, 6)
	everyMinOrHour := strings.HasPrefix(f[0], "*") || strings.HasPrefix(f[1], "*")

	first := after.In(loc)
	startDay := time.Date(first.Year(), first.Month(), first.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -2)
	var best time.Time
	for d := range 366 * 9 {
		day := startDay.AddDate(0, 0, d)
		if !best.IsZero() {
			bestLocal := best.In(loc)
			limit := time.Date(bestLocal.Year(), bestLocal.Month(), bestLocal.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, 2)
			if day.After(limit) {
				break
			}
		}
		if !months[int(day.Month())] || !dom[day.Day()] || !dow[int(day.Weekday())] {
			continue
		}
		for h := range 24 {
			if !hours[h] {
				continue
			}
			for m := range 60 {
				if !minutes[m] {
					continue
				}
				placed := placeWallClock(day.Year(), day.Month(), day.Day(), h, m, loc, everyMinOrHour)
				for _, inst := range placed {
					if inst.After(after) && (best.IsZero() || inst.Before(best)) {
						best = inst
					}
				}
			}
		}
	}
	return best
}

// placeWallClock mirrors Java ZoneRules.getValidOffsets(local) for a local wall-clock minute.
func placeWallClock(year int, month time.Month, day, hour, min int, loc *time.Location, bothOverlap bool) []time.Time {
	localUTC := time.Date(year, month, day, hour, min, 0, 0, time.UTC)
	// Probe offsets around this wall-clock time via ZoneBounds.
	probe := time.Date(year, month, day, hour, min, 0, 0, loc)
	start, end := probe.ZoneBounds()

	offsets := make([]int, 0, 2)
	seen := make(map[int]bool, 3)
	checkOffset := func(off int) {
		if seen[off] {
			return
		}
		seen[off] = true
		inst := localUTC.Add(-time.Duration(off) * time.Second).UTC()
		_, actual := inst.In(loc).Zone()
		if actual == off {
			offsets = append(offsets, off)
		}
	}

	// Collect candidate offsets from adjacent zone periods in chronological order.
	if !start.IsZero() {
		_, prevOff := start.Add(-time.Second).In(loc).Zone()
		checkOffset(prevOff)
	}
	_, curOff := probe.Zone()
	checkOffset(curOff)
	if !end.IsZero() {
		_, nextOff := end.In(loc).Zone()
		checkOffset(nextOff)
	}

	if len(offsets) == 0 {
		// Wall clock fell inside a gap: find the gap transition instant.
		if !start.IsZero() {
			_, prevOff := start.Add(-time.Second).In(loc).Zone()
			if curOff > prevOff {
				before := start.UTC().Add(time.Duration(prevOff) * time.Second)
				after := start.UTC().Add(time.Duration(curOff) * time.Second)
				if !localUTC.Before(before) && localUTC.Before(after) {
					return []time.Time{start.UTC()}
				}
			}
		}
		if !end.IsZero() {
			_, nextOff := end.In(loc).Zone()
			if nextOff > curOff {
				before := end.UTC().Add(time.Duration(curOff) * time.Second)
				after := end.UTC().Add(time.Duration(nextOff) * time.Second)
				if !localUTC.Before(before) && localUTC.Before(after) {
					return []time.Time{end.UTC()}
				}
			}
		}
		return []time.Time{probe.UTC()}
	}

	// Sort valid instants chronologically (earliest offset first = larger offset first).
	inst0 := localUTC.Add(-time.Duration(offsets[0]) * time.Second).UTC()
	if len(offsets) == 1 {
		return []time.Time{inst0}
	}
	inst1 := localUTC.Add(-time.Duration(offsets[1]) * time.Second).UTC()
	if inst1.Before(inst0) {
		inst0, inst1 = inst1, inst0
	}
	if bothOverlap {
		return []time.Time{inst0, inst1}
	}
	return []time.Time{inst0}
}

func parsePlainField(spec string, low, high int) []bool {
	out := make([]bool, high+1)
	for part := range strings.SplitSeq(spec, ",") {
		rs := strings.Split(part, "/")
		step := 1
		if len(rs) == 2 {
			step, _ = strconv.Atoi(rs[1])
		}
		from, to := low, high
		if rs[0] != "*" {
			r := strings.Split(rs[0], "-")
			from, _ = strconv.Atoi(r[0])
			to = from
			if len(r) == 2 {
				to, _ = strconv.Atoi(r[1])
			}
		}
		for v := from; v <= to; v += step {
			out[v] = true
		}
	}
	return out
}
