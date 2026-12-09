package cron

import (
	"container/list"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/storedtext"
)

const maxCached = 256

var (
	cacheMu    sync.Mutex
	cacheMap   = make(map[string]*list.Element)
	cacheOrder = list.New()
)

type cacheEntry struct {
	key    string
	parsed *parsedCron
}

type parsedCron struct {
	minutes           uint64 // bits 0..59
	hours             uint32 // bits 0..23
	daysOfMonth       uint32 // bits 1..31
	months            uint16 // bits 1..12
	daysOfWeek        uint8  // bits 0..6 (0 = Sunday)
	everyMinuteOrHour bool
}

var monthNames = map[string]int{
	"JAN": 1, "FEB": 2, "MAR": 3, "APR": 4,
	"MAY": 5, "JUN": 6, "JUL": 7, "AUG": 8,
	"SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

var dowNames = map[string]int{
	"SUN": 0, "MON": 1, "TUE": 2, "WED": 3,
	"THU": 4, "FRI": 5, "SAT": 6,
}

// Validate checks that expression is a valid 5-field Unix cron expression.
func Validate(expression string) error {
	_, err := parse(expression)
	return err
}

// Zone resolves an IANA time zone name or java.time.ZoneId offset form ("Z", "+05:30",
// "UTC+02:00", "GMT-04:00", "UT"). Empty and "Local" are rejected; use nil for UTC.
func Zone(id *string) (*time.Location, error) {
	if id == nil {
		return time.UTC, nil
	}
	loc, _, err := ParseZone(*id)
	return loc, err
}

// ParseZone parses a portable time zone ID (IANA name or java.time.ZoneId offset form) and
// returns both the *time.Location and the canonical ZoneId string compatible with Java's ZoneId.of.
func ParseZone(id string) (*time.Location, string, error) {
	if storedtext.IsBlank(id) || strings.EqualFold(id, "Local") {
		return nil, "", btherr.Validationf("unknown time zone %s", id)
	}
	switch id {
	case "Z":
		return time.FixedZone("Z", 0), "Z", nil
	case "UTC":
		return time.UTC, "UTC", nil
	case "GMT", "UT":
		return time.FixedZone(id, 0), id, nil
	}
	if sec, canonical, ok := parseZoneOffset(id); ok {
		return time.FixedZone(canonical, sec), canonical, nil
	}
	for _, prefix := range []string{"UTC", "GMT", "UT"} {
		if strings.HasPrefix(id, prefix) && len(id) > len(prefix) {
			rest := id[len(prefix):]
			if sec, canonical, ok := parseZoneOffset(rest); ok {
				if sec == 0 {
					return time.FixedZone(prefix, 0), prefix, nil
				}
				name := prefix + canonical
				return time.FixedZone(name, sec), name, nil
			}
		}
	}
	loc, err := time.LoadLocation(id)
	if err != nil {
		return nil, "", btherr.Validationf("unknown time zone %s", id)
	}
	return loc, id, nil
}

// CanonicalZoneID validates that loc can be serialized portably across Go and Java (ZoneId.of)
// and returns its canonical zone ID. A nil location returns ("", nil).
func CanonicalZoneID(loc *time.Location) (string, error) {
	if loc == nil {
		return "", nil
	}
	if loc == time.Local || strings.EqualFold(loc.String(), "Local") {
		return "", btherr.Validation("time.Local is not portable across runners; use an explicit IANA zone or UTC")
	}
	_, canonical, err := ParseZone(loc.String())
	if err != nil {
		return "", err
	}
	return canonical, nil
}

// parseZoneOffset parses java.time.ZoneOffset forms ([+-]H, [+-]HH, [+-]HHMM, [+-]HH:MM,
// [+-]HHMMSS, [+-]HH:MM:SS) within [-18:00:00, +18:00:00].
func parseZoneOffset(s string) (int, string, bool) {
	if len(s) < 2 || (s[0] != '+' && s[0] != '-') {
		return 0, "", false
	}
	sign := 1
	if s[0] == '-' {
		sign = -1
	}
	rest := s[1:]
	var hStr, mStr, sStr string
	switch len(rest) {
	case 1, 2:
		hStr = rest
	case 4:
		hStr, mStr = rest[:2], rest[2:]
	case 5:
		if rest[2] != ':' {
			return 0, "", false
		}
		hStr, mStr = rest[:2], rest[3:]
	case 6:
		hStr, mStr, sStr = rest[:2], rest[2:4], rest[4:]
	case 8:
		if rest[2] != ':' || rest[5] != ':' {
			return 0, "", false
		}
		hStr, mStr, sStr = rest[:2], rest[3:5], rest[6:]
	default:
		return 0, "", false
	}
	h, ok := parseUnsignedDigits(hStr)
	if !ok || h > 18 {
		return 0, "", false
	}
	m, sec := 0, 0
	if mStr != "" {
		if m, ok = parseUnsignedDigits(mStr); !ok || m > 59 {
			return 0, "", false
		}
	}
	if sStr != "" {
		if sec, ok = parseUnsignedDigits(sStr); !ok || sec > 59 {
			return 0, "", false
		}
	}
	total := h*3600 + m*60 + sec
	if total > 18*3600 {
		return 0, "", false
	}
	if total == 0 {
		return 0, "Z", true
	}
	prefix := "+"
	if sign < 0 {
		prefix = "-"
	}
	if sec != 0 {
		return sign * total, fmt.Sprintf("%s%02d:%02d:%02d", prefix, h, m, sec), true
	}
	return sign * total, fmt.Sprintf("%s%02d:%02d", prefix, h, m), true
}

func parseUnsignedDigits(s string) (int, bool) {
	if len(s) == 0 {
		return 0, false
	}
	n := 0
	for i := range len(s) {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
	}
	return n, true
}

// NextUTC returns the next fire time strictly after the given instant in UTC.
func NextUTC(expression string, after time.Time) (time.Time, bool, error) {
	return Next(expression, after, time.UTC)
}

// Next returns the next fire time strictly after the given instant in loc (UTC when nil).
// Wall-clock matches skipped by a spring-forward gap fire once at the transition instant.
// Matches in a fall-back overlap fire in both passes when the minute or hour field starts with '*',
// and in the first pass only otherwise.
func Next(expression string, after time.Time, loc *time.Location) (time.Time, bool, error) {
	p, err := getOrParse(expression)
	if err != nil {
		return time.Time{}, false, err
	}
	if loc == nil {
		loc = time.UTC
	}
	after = after.UTC()

	// Search one constant-offset stretch at a time using ZoneBounds, mirroring Cron.java.
	zoned := after.In(loc)
	_, offset := zoned.Zone()
	_, nextChange := zoned.ZoneBounds()

	localAfter := wallClock(after, offset)
	match, ok := p.nextMatch(localAfter)
	for ok {
		if !nextChange.IsZero() {
			localBefore := wallClock(nextChange, offset)
			if !match.Before(localBefore) {
				_, nextOffset := nextChange.In(loc).Zone()
				localAfterChange := wallClock(nextChange, nextOffset)
				isGap := nextOffset > offset
				isOverlap := nextOffset < offset
				if isGap && match.Before(localAfterChange) {
					return nextChange.UTC(), true, nil
				}
				offset = nextOffset
				if isOverlap && p.everyMinuteOrHour {
					match, ok = p.nextMatch(localAfterChange.Add(-time.Nanosecond))
				}
				_, nextChange = nextChange.In(loc).ZoneBounds()
				continue
			}
		}
		if !p.everyMinuteOrHour {
			if repeatEnd, isSecond := secondPass(loc, match, offset); isSecond {
				match, ok = p.nextMatch(repeatEnd.Add(-time.Nanosecond))
				continue
			}
		}
		return fromWallClock(match, offset), true, nil
	}
	return time.Time{}, false, nil
}

// Cached returns the number of parsed expressions currently cached; intended for tests.
func Cached() int {
	cacheMu.Lock()
	defer cacheMu.Unlock()
	return len(cacheMap)
}

// wallClock projects an instant at offsetSeconds into a UTC-tagged local wall-clock time.
func wallClock(t time.Time, offsetSeconds int) time.Time {
	return t.UTC().Add(time.Duration(offsetSeconds) * time.Second)
}

// fromWallClock converts a UTC-tagged local wall-clock time at offsetSeconds back to a UTC instant.
func fromWallClock(local time.Time, offsetSeconds int) time.Time {
	return local.Add(-time.Duration(offsetSeconds) * time.Second).UTC()
}

// secondPass reports whether local at offsetSeconds lies in the second pass of a fall-back overlap,
// returning the wall-clock end of the repeated stretch (dateTimeBefore of the transition).
func secondPass(loc *time.Location, local time.Time, offsetSeconds int) (time.Time, bool) {
	cand := fromWallClock(local, offsetSeconds)
	start, _ := cand.In(loc).ZoneBounds()
	if start.IsZero() {
		return time.Time{}, false
	}
	_, prevOffset := start.Add(-time.Second).In(loc).Zone()
	if prevOffset <= offsetSeconds {
		return time.Time{}, false
	}
	dtAfter := wallClock(start, offsetSeconds)
	dtBefore := wallClock(start, prevOffset)
	if !local.Before(dtAfter) && local.Before(dtBefore) {
		return dtBefore, true
	}
	return time.Time{}, false
}

func getOrParse(expression string) (*parsedCron, error) {
	if storedtext.IsBlank(expression) {
		return nil, invalidCron(expression, "empty expression")
	}
	norm := normalize(expression)

	cacheMu.Lock()
	if el, ok := cacheMap[norm]; ok {
		cacheOrder.MoveToFront(el)
		p := el.Value.(*cacheEntry).parsed
		cacheMu.Unlock()
		return p, nil
	}
	cacheMu.Unlock()

	p, err := parse(expression)
	if err != nil {
		return nil, err
	}

	cacheMu.Lock()
	defer cacheMu.Unlock()
	if el, ok := cacheMap[norm]; ok {
		cacheOrder.MoveToFront(el)
		return el.Value.(*cacheEntry).parsed, nil
	}
	el := cacheOrder.PushFront(&cacheEntry{key: norm, parsed: p})
	cacheMap[norm] = el
	if cacheOrder.Len() > maxCached {
		back := cacheOrder.Back()
		if back != nil {
			cacheOrder.Remove(back)
			delete(cacheMap, back.Value.(*cacheEntry).key)
		}
	}
	return p, nil
}

func normalize(expression string) string {
	return strings.Join(strings.Fields(expression), " ")
}

func invalidCron(expression, detail string) error {
	return btherr.Validationf("invalid cron expression (5 field unix format expected): %s: %s", expression, detail)
}

func parse(expression string) (*parsedCron, error) {
	if storedtext.IsBlank(expression) {
		return nil, invalidCron(expression, "blank expression")
	}
	fields := strings.Fields(expression)
	if len(fields) != 5 {
		return nil, invalidCron(expression, fmt.Sprintf("expected 5 fields, got %d", len(fields)))
	}

	mins, err := parseField(fields[0], 0, 59, nil, false)
	if err != nil {
		return nil, invalidCron(expression, "minute: "+err.Error())
	}
	hrs, err := parseField(fields[1], 0, 23, nil, false)
	if err != nil {
		return nil, invalidCron(expression, "hour: "+err.Error())
	}
	dom, err := parseField(fields[2], 1, 31, nil, false)
	if err != nil {
		return nil, invalidCron(expression, "day of month: "+err.Error())
	}
	mon, err := parseField(fields[3], 1, 12, monthNames, false)
	if err != nil {
		return nil, invalidCron(expression, "month: "+err.Error())
	}
	dow, err := parseField(fields[4], 0, 7, dowNames, true)
	if err != nil {
		return nil, invalidCron(expression, "day of week: "+err.Error())
	}

	return &parsedCron{
		minutes:           mins,
		hours:             uint32(hrs),
		daysOfMonth:       uint32(dom),
		months:            uint16(mon),
		daysOfWeek:        uint8(dow),
		everyMinuteOrHour: strings.HasPrefix(fields[0], "*") || strings.HasPrefix(fields[1], "*"),
	}, nil
}

func parseField(spec string, minVal, maxVal int, names map[string]int, isDow bool) (uint64, error) {
	if spec == "" {
		return 0, fmt.Errorf("empty field")
	}
	var bits uint64
	parts := strings.SplitSeq(spec, ",")
	for part := range parts {
		if part == "" {
			return 0, fmt.Errorf("empty list element")
		}
		rangeStr := part
		step := 1
		hasStep := false
		if before, after, ok := strings.Cut(part, "/"); ok {
			if strings.IndexByte(after, '/') >= 0 {
				return 0, fmt.Errorf("multiple '/' in %q", part)
			}
			rangeStr = before
			s, err := strconv.Atoi(after)
			if err != nil || s <= 0 {
				return 0, fmt.Errorf("invalid step in %q", part)
			}
			step = s
			hasStep = true
		}

		var start, end int
		if rangeStr == "*" {
			start = minVal
			end = maxVal
			if isDow {
				// Avoid double-wrapping 7 as 0 when stepping over '*'.
				end = 6
			}
		} else if dash := strings.IndexByte(rangeStr, '-'); dash >= 0 {
			if strings.IndexByte(rangeStr[dash+1:], '-') >= 0 {
				return 0, fmt.Errorf("multiple '-' in %q", part)
			}
			var err error
			start, err = parseAtom(rangeStr[:dash], minVal, maxVal, names)
			if err != nil {
				return 0, err
			}
			end, err = parseAtom(rangeStr[dash+1:], minVal, maxVal, names)
			if err != nil {
				return 0, err
			}
			if start > end {
				return 0, fmt.Errorf("range start %d exceeds end %d", start, end)
			}
		} else {
			v, err := parseAtom(rangeStr, minVal, maxVal, names)
			if err != nil {
				return 0, err
			}
			start = v
			if hasStep {
				end = maxVal
				if isDow {
					end = 6
				}
			} else {
				end = v
			}
		}

		for v := start; v <= end; v += step {
			bit := v
			if isDow && bit == 7 {
				bit = 0
			}
			bits |= 1 << uint(bit)
		}
	}
	if bits == 0 {
		return 0, fmt.Errorf("field matches no values")
	}
	return bits, nil
}

func parseAtom(s string, minVal, maxVal int, names map[string]int) (int, error) {
	if s == "" {
		return 0, fmt.Errorf("empty value")
	}
	if names != nil {
		if v, ok := names[strings.ToUpper(s)]; ok {
			return v, nil
		}
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		return 0, fmt.Errorf("invalid value %q", s)
	}
	if v < minVal || v > maxVal {
		return 0, fmt.Errorf("value %d out of range [%d, %d]", v, minVal, maxVal)
	}
	return v, nil
}

func (p *parsedCron) dayMatches(year int, month time.Month, day int) bool {
	domHit := (p.daysOfMonth & (1 << uint(day))) != 0
	dow := int(time.Date(year, month, day, 0, 0, 0, 0, time.UTC).Weekday())
	dowHit := (p.daysOfWeek & (1 << uint(dow))) != 0
	// cron-utils UNIX definition intersects DOM and DOW (verified against CronTest.plainSearch).
	return domHit && dowHit
}

// nextMatch finds the next wall-clock minute strictly after local (UTC-tagged).
func (p *parsedCron) nextMatch(local time.Time) (time.Time, bool) {
	// Advance strictly past local to the next whole minute.
	cand := time.Date(local.Year(), local.Month(), local.Day(), local.Hour(), local.Minute(), 0, 0, time.UTC)
	if !cand.After(local) {
		cand = cand.Add(time.Minute)
	}

	maxYear := cand.Year() + 28
	year := cand.Year()
	month := int(cand.Month())
	day := cand.Day()
	hour := cand.Hour()
	minute := cand.Minute()

	for year <= maxYear {
		if (p.months & (1 << uint(month))) == 0 {
			month++
			if month > 12 {
				month = 1
				year++
			}
			day, hour, minute = 1, 0, 0
			continue
		}

		dim := daysInMonth(year, time.Month(month))
		if day > dim {
			month++
			if month > 12 {
				month = 1
				year++
			}
			day, hour, minute = 1, 0, 0
			continue
		}

		if !p.dayMatches(year, time.Month(month), day) {
			day++
			hour, minute = 0, 0
			continue
		}

		if (p.hours & (1 << uint(hour))) == 0 {
			nextHour, found := nextBit32(p.hours, hour+1, 23)
			if !found {
				day++
				hour, minute = 0, 0
			} else {
				hour = nextHour
				minute = 0
			}
			continue
		}

		if (p.minutes & (1 << uint(minute))) == 0 {
			nextMin, found := nextBit64(p.minutes, minute+1, 59)
			if !found {
				hour++
				minute = 0
				if hour > 23 {
					day++
					hour = 0
				}
			} else {
				minute = nextMin
			}
			continue
		}

		return time.Date(year, time.Month(month), day, hour, minute, 0, 0, time.UTC), true
	}
	return time.Time{}, false
}

func daysInMonth(year int, month time.Month) int {
	return time.Date(year, month+1, 0, 0, 0, 0, 0, time.UTC).Day()
}

func nextBit32(mask uint32, from, max int) (int, bool) {
	for i := from; i <= max; i++ {
		if (mask & (1 << uint(i))) != 0 {
			return i, true
		}
	}
	return 0, false
}

func nextBit64(mask uint64, from, max int) (int, bool) {
	for i := from; i <= max; i++ {
		if (mask & (1 << uint(i))) != 0 {
			return i, true
		}
	}
	return 0, false
}
