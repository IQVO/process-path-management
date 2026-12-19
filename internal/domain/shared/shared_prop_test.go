package shared_test

import (
	"slices"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/process-path-management/internal/domain/shared"
)

var propDemandSources = []string{"CUSTOMER_ORDER", "STOCK_TRANSFER", "SLOT_RELOCATION", "INVENTORY_CONTROL", "REPLENISHMENT"}

// TestParseIntakeAcceptsExactlyDistinctKnownSourcesProp: a list parses iff every entry is a known demand source and no
// entry repeats; the result is the same set in canonical (sorted) order whatever the input order.
func TestParseIntakeAcceptsExactlyDistinctKnownSourcesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		// mostly known values (so duplicates are common), sometimes corrupted ones
		entry := rapid.SampledFrom(propDemandSources)
		if rapid.IntRange(0, 3).Draw(t, "corrupt") == 0 {
			entry = rapid.OneOf(entry, rapid.SampledFrom([]string{"", "customer_order", " CUSTOMER_ORDER", "NOPE"}), rapid.String())
		}
		values := rapid.SliceOfN(entry, 0, 8).Draw(t, "values")
		got, err := shared.ParseIntake(values)

		want := true
		seen := map[string]bool{}
		for _, v := range values {
			if !slices.Contains(propDemandSources, v) || seen[v] {
				want = false
			}
			seen[v] = true
		}
		if (err == nil) != want {
			t.Fatalf("ParseIntake(%q) err = %v, want accepted = %v", values, err, want)
		}
		if err != nil {
			return
		}
		sorted := slices.Sorted(slices.Values(values))
		if !slices.Equal(got.Strings(), sorted) || got.IsEmpty() != (len(values) == 0) {
			t.Fatalf("ParseIntake(%q).Strings() = %q, want %q", values, got.Strings(), sorted)
		}
		for _, v := range values {
			if !got.Contains(shared.DemandSource(v)) {
				t.Fatalf("intake %q does not contain %q", got.Strings(), v)
			}
		}
	})
}

// TestIntakeRoundTripsAndIsOrderInsensitiveProp: Strings() is a valid input of ParseIntake that gives an equal intake,
// and any permutation of the same distinct sources gives an equal intake.
func TestIntakeRoundTripsAndIsOrderInsensitiveProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		values := rapid.SliceOfNDistinct(rapid.SampledFrom(propDemandSources), 0, len(propDemandSources), rapid.ID[string]).Draw(t, "values")
		a, err := shared.ParseIntake(values)
		if err != nil {
			t.Fatal(err)
		}
		shuffled := rapid.Permutation(values).Draw(t, "permutation")
		b, err := shared.ParseIntake(shuffled)
		if err != nil || !a.Equal(b) {
			t.Fatalf("permutation %q of %q parsed to %q (err %v)", shuffled, values, b.Strings(), err)
		}
		back, err := shared.ParseIntake(a.Strings())
		if err != nil || !back.Equal(a) {
			t.Fatalf("Parse(Strings(x)) = %q (err %v), want %q", back.Strings(), err, a.Strings())
		}
	})
}

// TestIntakeValuesAreIsolatedFromTheirViewsProp: mutating a slice returned by Sources/Strings never changes the intake.
func TestIntakeValuesAreIsolatedFromTheirViewsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		values := rapid.SliceOfNDistinct(rapid.SampledFrom(propDemandSources), 1, len(propDemandSources), rapid.ID[string]).Draw(t, "values")
		in, err := shared.ParseIntake(values)
		if err != nil {
			t.Fatal(err)
		}
		before := in.Strings()
		src, strs := in.Sources(), in.Strings()
		for i := range src {
			src[i] = "X"
			strs[i] = "X"
		}
		if !slices.Equal(in.Strings(), before) {
			t.Fatalf("intake changed through a returned slice: %q -> %q", before, in.Strings())
		}
	})
}

// TestParseDestinationLocationRoleAcceptsOnlyTheKnownRolesProp: Parse(String(x)) == x for the four values and every other
// string is rejected, so a persisted role is always one of the documented ones.
func TestParseDestinationLocationRoleAcceptsOnlyTheKnownRolesProp(t *testing.T) {
	known := []string{"", "Drop", "WorkCenter", "Shipping"}
	var nearMisses []string // every known role with one character dropped or one character added
	for _, k := range known[1:] {
		for i := range k {
			nearMisses = append(nearMisses, k[:i]+k[i+1:], k[:i]+"x"+k[i:])
		}
		nearMisses = append(nearMisses, k+"x", k+"\x00", " "+k, strings.ToLower(k), strings.ToUpper(k))
	}
	for _, s := range nearMisses { // exhaustive: random strings almost never land next to a known role
		if got, err := shared.ParseDestinationLocationRole(s); err == nil || got != "" {
			t.Fatalf("Parse(%q) = %q, %v, want a rejection", s, got, err)
		}
	}
	rapid.Check(t, func(t *rapid.T) {
		s := rapid.OneOf(rapid.SampledFrom(known), rapid.SampledFrom(nearMisses), rapid.String()).Draw(t, "s")
		got, err := shared.ParseDestinationLocationRole(s)
		if slices.Contains(known, s) {
			if err != nil || string(got) != s {
				t.Fatalf("Parse(%q) = %q, %v", s, got, err)
			}
			return
		}
		if err == nil || got != "" {
			t.Fatalf("Parse(%q) = %q, %v, want a rejection", s, got, err)
		}
	})
}

// TestEligibilityEqualIsAnEquivalenceAndCopiesItsInputProp: an eligibility equals a copy built from its own accessors, is
// equal to itself, and is unaffected by later changes to the slices and pointer it was built from.
func TestEligibilityEqualIsAnEquivalenceAndCopiesItsInputProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		attrs := rapid.SliceOfN(rapid.StringMatching(`[a-z]{1,4}`), 0, 4)
		req, excl := attrs.Draw(t, "required"), attrs.Draw(t, "excluded")
		var maxUnits *int
		if rapid.Bool().Draw(t, "hasMax") {
			n := rapid.IntRange(0, 50).Draw(t, "max")
			maxUnits = &n
		}
		e := shared.NewEligibility(maxUnits, req, excl, rapid.Bool().Draw(t, "nonSortable"))
		again := shared.NewEligibility(e.MaxUnitsPerLine(), e.RequiredProductAttributes(), e.ExcludedProductAttributes(), e.NonSortable())
		self := e
		if !e.Equal(self) || !e.Equal(again) || !again.Equal(e) {
			t.Fatalf("eligibility %+v is not equal to its rebuilt copy", e)
		}
		for i := range req {
			req[i] = "mutated"
		}
		if maxUnits != nil {
			*maxUnits++
		}
		if !e.Equal(again) {
			t.Fatalf("eligibility changed when its inputs were mutated: %+v vs %+v", e, again)
		}
		flipped := shared.NewEligibility(again.MaxUnitsPerLine(), again.RequiredProductAttributes(), again.ExcludedProductAttributes(), !again.NonSortable())
		if e.Equal(flipped) {
			t.Fatal("eligibilities differing in nonSortable compare equal")
		}
	})
}
