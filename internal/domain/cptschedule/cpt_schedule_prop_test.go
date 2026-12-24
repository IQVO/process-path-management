package cptschedule

import (
	"errors"
	"regexp"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/process-path-management/internal/domain/shared"
)

var propLocalTime = regexp.MustCompile(`^([01][0-9]|2[0-3]):[0-5][0-9]$`)

// TestNewCutoffLocalTimeIsExactlyHHMMProp: the 24-hour HH:MM form is accepted for every valid time and for nothing else,
// whatever the other (valid) fields are.
func TestNewCutoffLocalTimeIsExactlyHHMMProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		hh, mm := rapid.IntRange(0, 29).Draw(t, "hh"), rapid.IntRange(0, 69).Draw(t, "mm")
		local := rapid.OneOf(
			rapid.Just(time.Date(2026, 1, 1, hh%24, mm%60, 0, 0, time.UTC).Format("15:04")),
			rapid.StringMatching(`[0-9]{2}:[0-9]{2}`),
			rapid.StringMatching(`[0-9:a-z ]{0,6}`),
			rapid.SampledFrom([]string{"", "24:00", "23:60", "9:30", "09:3", "09-30", "٠٩:٣٠", "09:30\n", "+9:30"}),
		).Draw(t, "localTime")
		c, err := NewCutoff("c1", local, []Weekday{Monday}, "ground", []shared.PathId{"PICK"})
		switch {
		case local == "":
			if !errors.Is(err, ErrEmptyLocalTime) {
				t.Fatalf("NewCutoff(%q) = %v, want ErrEmptyLocalTime", local, err)
			}
		case propLocalTime.MatchString(local):
			if err != nil || c.LocalTime() != local {
				t.Fatalf("NewCutoff(%q) = %+v, %v, want accepted", local, c, err)
			}
		default:
			if !errors.Is(err, ErrInvalidLocalTime) {
				t.Fatalf("NewCutoff(%q) = %v, want ErrInvalidLocalTime", local, err)
			}
		}
	})
}

// TestNewCutoffReportsTheFirstBrokenRuleProp: the checks run in the documented order and a cutoff is accepted iff all hold;
// an accepted cutoff does not alias the caller's slices.
func TestNewCutoffReportsTheFirstBrokenRuleProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cptID := rapid.SampledFrom([]string{"", "c1"}).Draw(t, "cptId")
		local := rapid.SampledFrom([]string{"", "15:00", "99:99"}).Draw(t, "local")
		days := rapid.SliceOfN(rapid.SampledFrom([]Weekday{Monday, Sunday, "Mon ", "mon", "Funday"}), 0, 3).Draw(t, "days")
		ship := rapid.SampledFrom([]string{"", "ground"}).Draw(t, "ship")
		ids := rapid.SliceOfN(rapid.SampledFrom([]shared.PathId{"PICK", "PACK"}), 0, 2).Draw(t, "ids")

		want := error(nil)
		switch {
		case cptID == "":
			want = ErrEmptyCptId
		case local == "":
			want = ErrEmptyLocalTime
		case local == "99:99":
			want = ErrInvalidLocalTime
		case len(days) == 0:
			want = ErrNoDaysOfWeek
		case slices.ContainsFunc(days, func(d Weekday) bool { return !validWeekdays[d] }):
			want = ErrInvalidDayOfWeek
		case ship == "":
			want = ErrEmptyShipMethod
		case len(ids) == 0:
			want = ErrNoEligiblePathIds
		}
		c, err := NewCutoff(cptID, local, days, ship, ids)
		if want != nil {
			if !errors.Is(err, want) {
				t.Fatalf("NewCutoff = %v, want %v", err, want)
			}
			return
		}
		if err != nil {
			t.Fatalf("NewCutoff = %v, want accepted", err)
		}
		wantDays, wantIDs := slices.Clone(days), slices.Clone(ids)
		for i := range days {
			days[i] = "mutated"
		}
		for i := range ids {
			ids[i] = "mutated"
		}
		if !slices.Equal(c.DaysOfWeek(), wantDays) || !slices.Equal(c.EligiblePathIds(), wantIDs) {
			t.Fatalf("cutoff aliases its input slices: %v %v", c.DaysOfWeek(), c.EligiblePathIds())
		}
	})
}
