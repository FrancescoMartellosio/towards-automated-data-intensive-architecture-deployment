package analyticsservice

import (
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	cron "github.com/robfig/cron/v3"

	analyticsservicepb "github.com/nitrictech/nitric/core/pkg/proto/analyticsservice/v1"
)


// edgesSchedule derives an itemSchedule from a slice of edges. Interval edges
// take priority over cron edges; when multiple intervals are present the
// shortest wins. Returns a zero itemSchedule when no edge carries a schedule.
func edgesSchedule(edges []*analyticsservicepb.Edge) itemSchedule {
	var bestInterval time.Duration
	var bestCron cron.Schedule
	for _, e := range edges {
		if e.GetSchedule() == nil {
			continue
		}
		if iv := e.GetSchedule().GetInterval(); iv != "" {
			if d := parseIntervalString(iv); d > 0 && (bestInterval == 0 || d < bestInterval) {
				bestInterval = d
				bestCron = nil
			}
		}
		if c := e.GetSchedule().GetCron(); c != "" && bestInterval == 0 && bestCron == nil {
			sched, err := cron.ParseStandard(c)
			if err != nil {
				log.Printf("[Analytics] invalid cron expression %q: %v (ignored)", c, err)
				continue
			}
			bestCron = sched
		}
	}
	if bestInterval > 0 {
		return itemSchedule{interval: bestInterval}
	}
	if bestCron != nil {
		return itemSchedule{cronSched: bestCron}
	}
	return itemSchedule{}
}

// inEdgeSchedule returns the itemSchedule for nodeID derived from its incoming edges.
func inEdgeSchedule(nodeID string, inEdges map[string][]*analyticsservicepb.Edge) itemSchedule {
	return edgesSchedule(inEdges[nodeID])
}

func parseIntervalString(s string) time.Duration {
	parts := strings.Fields(strings.ToLower(s))
	if len(parts) < 2 {
		return 0
	}
	n, err := strconv.Atoi(parts[0])
	if err != nil || n <= 0 {
		return 0
	}
	switch parts[1] {
	case "second", "seconds", "sec", "s":
		return time.Duration(n) * time.Second
	case "minute", "minutes", "min", "m":
		return time.Duration(n) * time.Minute
	case "hour", "hours", "h":
		return time.Duration(n) * time.Hour
	case "day", "days", "d":
		return time.Duration(n) * 24 * time.Hour
	}
	return 0
}

// buildTumblingWindowExpr returns a PostgreSQL expression that evaluates to the
// start timestamp of the tumbling window containing timeColExpr for the given
// duration. Windows are epoch-aligned. Supported formats: "N seconds", "N minutes",
// "N hours", "N days" 
func buildTumblingWindowExpr(timeColExpr, duration string) (string, error) {
	d := parseIntervalString(duration)
	if d <= 0 {
		return "", fmt.Errorf(
			"unsupported window duration %q — use formats like '5 minutes', '1 hour', '30 seconds'",
			duration,
		)
	}
	switch {
	case d%(24*time.Hour) == 0:
		n := int(d / (24 * time.Hour))
		if n == 1 {
			return fmt.Sprintf("date_trunc('day', %s)", timeColExpr), nil
		}
		secs := n * 86400
		return fmt.Sprintf(
			"to_timestamp((extract(epoch from %s)::bigint / %d) * %d)",
			timeColExpr, secs, secs,
		), nil
	case d%time.Hour == 0:
		n := int(d / time.Hour)
		if n == 1 {
			return fmt.Sprintf("date_trunc('hour', %s)", timeColExpr), nil
		}
		secs := n * 3600
		return fmt.Sprintf(
			"to_timestamp((extract(epoch from %s)::bigint / %d) * %d)",
			timeColExpr, secs, secs,
		), nil
	case d%time.Minute == 0:
		n := int(d / time.Minute)
		if n == 1 {
			return fmt.Sprintf("date_trunc('minute', %s)", timeColExpr), nil
		}
		secs := n * 60
		return fmt.Sprintf(
			"to_timestamp((extract(epoch from %s)::bigint / %d) * %d)",
			timeColExpr, secs, secs,
		), nil
	default:
		n := int(d / time.Second)
		if n == 1 {
			return fmt.Sprintf("date_trunc('second', %s)", timeColExpr), nil
		}
		return fmt.Sprintf(
			"to_timestamp((extract(epoch from %s)::bigint / %d) * %d)",
			timeColExpr, n, n,
		), nil
	}
}
