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

// TestNewCutoffLocalTimeIsExactlyHHMM: the 24-hour HH:MM form is accepted for every valid time and for nothing else,
// whatever the other (valid) fields are.
func TestNewCutoffLocalTimeIsExactlyHHMM(t *testing.T) {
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

// TestNewCutoffReportsTheFirstBrokenRule: the checks run in the documented order and a cutoff is accepted iff all hold;
// an accepted cutoff does not alias the caller's slices.
func TestNewCutoffReportsTheFirstBrokenRule(t *testing.T) {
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

func propCutoffs(t *rapid.T, label string) []Cutoff {
	n := rapid.IntRange(0, 4).Draw(t, label+"N")
	out := make([]Cutoff, 0, n)
	for i := 0; i < n; i++ {
		id := rapid.SampledFrom([]string{"c1", "c2", "c3"}).Draw(t, label+"Id")
		local := rapid.SampledFrom([]string{"09:00", "15:00", "21:30"}).Draw(t, label+"Local")
		days := rapid.SliceOfNDistinct(rapid.SampledFrom([]Weekday{Monday, Tuesday, Friday, Sunday}), 1, 3, rapid.ID[Weekday]).Draw(t, label+"Days")
		ids := rapid.SliceOfN(rapid.SampledFrom([]shared.PathId{"PICK", "PACK", "REBIN", "SLAM"}), 1, 3).Draw(t, label+"Paths")
		c, err := NewCutoff(id, local, days, "ground", ids)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, c)
	}
	return out
}

func propZone(t *rapid.T, label string) string {
	return rapid.SampledFrom([]string{"UTC", "America/Sao_Paulo", "Europe/Berlin", "", "Mars/Olympus"}).Draw(t, label)
}

// propScheduleModel is the oracle of one CPTSchedule: Revise is validated first (a refusal changes nothing), a revision
// that equals the current content is a no-op that leaves updatedAt alone, anything else replaces the content.
type propScheduleModel struct {
	s         *CPTSchedule
	now       time.Time
	zone      string
	cutoffs   []Cutoff
	updatedAt time.Time
}

func propValidity(zone string, cutoffs []Cutoff) error {
	switch {
	case zone == "":
		return ErrEmptyTimezone
	case zone == "Mars/Olympus":
		return ErrInvalidTimezone
	case len(cutoffs) == 0:
		return ErrNoCutoffs
	}
	seen := map[string]bool{}
	for _, c := range cutoffs {
		if seen[c.CptId()] {
			return ErrDuplicateCptId
		}
		seen[c.CptId()] = true
	}
	return nil
}

func (m *propScheduleModel) revise(t *rapid.T) {
	m.now = m.now.Add(time.Duration(rapid.IntRange(0, 60).Draw(t, "minutes")) * time.Minute)
	zone, cutoffs := propZone(t, "zone"), propCutoffs(t, "cutoffs")
	if rapid.IntRange(0, 2).Draw(t, "same") == 0 {
		zone, cutoffs = m.zone, slices.Clone(m.cutoffs)
	}
	changed, err := m.s.Revise(zone, cutoffs, m.now)
	if want := propValidity(zone, cutoffs); want != nil {
		if !errors.Is(err, want) || changed {
			t.Fatalf("Revise(%q, %d cutoffs) = %v, %v, want %v", zone, len(cutoffs), changed, err, want)
		}
		return
	}
	same := zone == m.zone && slices.EqualFunc(cutoffs, m.cutoffs, propCutoffEqual)
	if err != nil || changed == same {
		t.Fatalf("Revise = %v, %v; same content = %v", changed, err, same)
	}
	if changed {
		m.zone, m.cutoffs, m.updatedAt = zone, slices.Clone(cutoffs), m.now
	}
}

func propCutoffEqual(a, b Cutoff) bool {
	return a.CptId() == b.CptId() && a.LocalTime() == b.LocalTime() && a.ShipMethod() == b.ShipMethod() &&
		slices.Equal(a.DaysOfWeek(), b.DaysOfWeek()) && slices.Equal(a.EligiblePathIds(), b.EligiblePathIds())
}

func (m *propScheduleModel) check(t *rapid.T) {
	s := m.s
	if s.Timezone() != m.zone || !slices.EqualFunc(s.Cutoffs(), m.cutoffs, propCutoffEqual) || !s.UpdatedAt().Equal(m.updatedAt) {
		t.Fatalf("schedule = %q %d cutoffs updated %v; oracle = %q %d cutoffs updated %v", s.Timezone(), len(s.Cutoffs()), s.UpdatedAt(), m.zone, len(m.cutoffs), m.updatedAt)
	}
	var union []shared.PathId
	for _, c := range m.cutoffs {
		union = append(union, c.EligiblePathIds()...)
	}
	slices.Sort(union)
	union = slices.Compact(union)
	if got := s.AllEligiblePathIds(); !slices.Equal(got, union) {
		t.Fatalf("AllEligiblePathIds = %v, want the sorted distinct union %v", got, union)
	}
	cs := s.Cutoffs()
	if len(cs) > 0 {
		cs[0] = Cutoff{}
		if len(s.Cutoffs()) != len(m.cutoffs) || s.Cutoffs()[0].CptId() == "" {
			t.Fatal("Cutoffs leaks its backing slice")
		}
	}
	if _, err := time.LoadLocation(s.Timezone()); err != nil || len(s.Cutoffs()) == 0 {
		t.Fatalf("construction invariant broken: zone %q (%v), %d cutoffs", s.Timezone(), err, len(s.Cutoffs()))
	}
}

// TestCPTScheduleFollowsItsModel runs random Revise sequences (valid, invalid, duplicate cptIds, no-op) against the
// oracle above.
func TestCPTScheduleFollowsItsModel(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		now := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
		c, err := NewCutoff("c1", "15:00", []Weekday{Monday}, "ground", []shared.PathId{"PICK"})
		if err != nil {
			t.Fatal(err)
		}
		s, err := Define("sp1", "UTC", []Cutoff{c}, now)
		if err != nil {
			t.Fatal(err)
		}
		m := &propScheduleModel{s: s, now: now, zone: "UTC", cutoffs: []Cutoff{c}, updatedAt: now}
		m.check(t)
		t.Repeat(map[string]func(*rapid.T){"revise": m.revise, "": m.check})
	})
}
