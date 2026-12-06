package scheduler

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// CronExpr represents a parsed 5-field cron expression or @every interval.
type CronExpr struct {
	every time.Duration

	minutes     uint64
	hours       uint32
	dom         uint32
	months      uint16
	dow         uint8
	domWildcard bool
	dowWildcard bool
}

// ParseCron parses standard 5-field cron expressions ("min hour dom month dow")
// as well as @hourly, @daily, @weekly, @monthly, and "@every <duration>".
func ParseCron(spec string) (CronExpr, error) {
	s := strings.TrimSpace(spec)
	if s == "" {
		return CronExpr{}, fmt.Errorf("cron schedule must not be empty")
	}

	if strings.HasPrefix(s, "@") {
		switch strings.ToLower(s) {
		case "@hourly":
			return ParseCron("0 * * * *")
		case "@daily", "@midnight":
			return ParseCron("0 0 * * *")
		case "@weekly":
			return ParseCron("0 0 * * 0")
		case "@monthly":
			return ParseCron("0 0 1 * *")
		}
		if strings.HasPrefix(strings.ToLower(s), "@every ") {
			rawDur := strings.TrimSpace(s[len("@every "):])
			d, err := time.ParseDuration(rawDur)
			if err != nil {
				return CronExpr{}, fmt.Errorf("invalid @every duration %q: %w", rawDur, err)
			}
			if d < time.Second {
				return CronExpr{}, fmt.Errorf("@every duration must be >= 1s")
			}
			return CronExpr{every: d}, nil
		}
		return CronExpr{}, fmt.Errorf("unsupported cron descriptor %q", s)
	}

	fields := strings.Fields(s)
	if len(fields) != 5 {
		return CronExpr{}, fmt.Errorf("expected 5 cron fields, got %d", len(fields))
	}

	mins, _, err := parseField(fields[0], 0, 59, false)
	if err != nil {
		return CronExpr{}, fmt.Errorf("minute field: %w", err)
	}
	hrs, _, err := parseField(fields[1], 0, 23, false)
	if err != nil {
		return CronExpr{}, fmt.Errorf("hour field: %w", err)
	}
	dom, domWild, err := parseField(fields[2], 1, 31, false)
	if err != nil {
		return CronExpr{}, fmt.Errorf("day-of-month field: %w", err)
	}
	months, _, err := parseField(fields[3], 1, 12, false)
	if err != nil {
		return CronExpr{}, fmt.Errorf("month field: %w", err)
	}
	dow, dowWild, err := parseField(fields[4], 0, 7, true)
	if err != nil {
		return CronExpr{}, fmt.Errorf("day-of-week field: %w", err)
	}

	return CronExpr{
		minutes:     mins,
		hours:       uint32(hrs),
		dom:         uint32(dom),
		months:      uint16(months),
		dow:         uint8(dow),
		domWildcard: domWild,
		dowWildcard: dowWild,
	}, nil
}

// Next returns the first timestamp strictly after t that satisfies the schedule.
func (c CronExpr) Next(after time.Time) time.Time {
	if c.every > 0 {
		return after.Truncate(time.Second).Add(c.every)
	}

	t := after.Truncate(time.Minute).Add(time.Minute)
	limit := t.AddDate(5, 0, 0)

	for t.Before(limit) {
		if (c.months & (1 << uint(t.Month()))) == 0 {
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, t.Location())
			continue
		}
		if !c.matchDay(t) {
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, t.Location())
			continue
		}
		if (c.hours & (1 << uint(t.Hour()))) == 0 {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, t.Location())
			continue
		}
		if (c.minutes & (1 << uint(t.Minute()))) == 0 {
			t = t.Add(time.Minute)
			continue
		}
		return t
	}
	return time.Time{}
}

func (c CronExpr) matchDay(t time.Time) bool {
	domMatch := (c.dom & (1 << uint(t.Day()))) != 0
	dowMatch := (c.dow & (1 << uint(t.Weekday()))) != 0
	switch {
	case c.domWildcard && c.dowWildcard:
		return true
	case c.domWildcard:
		return dowMatch
	case c.dowWildcard:
		return domMatch
	default:
		// Standard Vixie cron semantics: when both DOM and DOW are restricted, match either.
		return domMatch || dowMatch
	}
}

func parseField(field string, minVal, maxVal int, wrapSevenToZero bool) (uint64, bool, error) {
	isWild := field == "*"
	var bits uint64

	for _, part := range strings.Split(field, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return 0, false, fmt.Errorf("empty list segment in %q", field)
		}

		step := 1
		rangeExpr := part
		if strings.Contains(part, "/") {
			pieces := strings.Split(part, "/")
			if len(pieces) != 2 {
				return 0, false, fmt.Errorf("invalid step syntax %q", part)
			}
			rangeExpr = pieces[0]
			var err error
			step, err = strconv.Atoi(pieces[1])
			if err != nil || step <= 0 {
				return 0, false, fmt.Errorf("invalid step %q", pieces[1])
			}
		}

		var start, end int
		switch {
		case rangeExpr == "*":
			start, end = minVal, maxVal
			if wrapSevenToZero {
				end = 6
			}
		case strings.Contains(rangeExpr, "-"):
			bounds := strings.Split(rangeExpr, "-")
			if len(bounds) != 2 {
				return 0, false, fmt.Errorf("invalid range %q", rangeExpr)
			}
			var err error
			start, err = strconv.Atoi(bounds[0])
			if err != nil {
				return 0, false, fmt.Errorf("invalid range start %q", bounds[0])
			}
			end, err = strconv.Atoi(bounds[1])
			if err != nil {
				return 0, false, fmt.Errorf("invalid range end %q", bounds[1])
			}
			if start < minVal || end > maxVal || start > end {
				return 0, false, fmt.Errorf("range %d-%d out of bounds [%d,%d]", start, end, minVal, maxVal)
			}
		default:
			val, err := strconv.Atoi(rangeExpr)
			if err != nil {
				return 0, false, fmt.Errorf("invalid value %q", rangeExpr)
			}
			if val < minVal || val > maxVal {
				return 0, false, fmt.Errorf("value %d out of bounds [%d,%d]", val, minVal, maxVal)
			}
			start = val
			if strings.Contains(part, "/") {
				end = maxVal
				if wrapSevenToZero {
					end = 6
				}
			} else {
				end = val
			}
		}

		for v := start; v <= end; v += step {
			bit := v
			if wrapSevenToZero && bit == 7 {
				bit = 0
			}
			bits |= 1 << uint(bit)
		}
	}

	if bits == 0 {
		return 0, false, fmt.Errorf("field %q matched no values", field)
	}
	return bits, isWild, nil
}
