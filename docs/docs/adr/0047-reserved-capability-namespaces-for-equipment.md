---
id: 0047-reserved-capability-namespaces-for-equipment
slug: /adr/0047-reserved-capability-namespaces-for-equipment
title: "0047. Three namespaced capability families are reserved for equipment-aware work; this service does not validate them"
sidebar_label: "0047. Reserved capability namespaces"
description: "ADR 0047: process-path-management, as owner of the capability vocabulary, reserves three namespaces (access:<class>, hu:<unit>, equip:<type code>), records who may produce each (derived per task by the dispatch context, granted by equipment types, never carried by a path beyond its one family capability), decides that nothing here validates the prefixes and states the cost, and keeps automation and WCS-tier vocabulary out of the namespaces."
---

# 0047. Three namespaced capability families are reserved for equipment-aware work; this service does not validate them

## Status

Accepted (2026-12-22). Documentation only: no REST, event, MCP, A2A, migration
or data-model change. Builds on
[ADR 0010](./0010-fulfillment-capability-contract.md) (the path publishes the
capabilities it requires) and respects the boundary drawn by
[ADR 0008](./0008-fclm-aligned-process-path-families.md) (equipment-tier
vocabulary stays out of the path catalogue).

## Context

A `Capability` is a free string (`shared.Capability`). It is the one vocabulary
that three contexts already share: this service says which capabilities a path
requires, `workforce-management` records which ones an associate holds
(`Certification`), and `fulfillment-execution` records which ones a station
offers (`Station.Capability`) and matches the two when it hands out work. This
service has always been described as the authoritative SOURCE for which
capabilities a path requires, and as not inventing a new vocabulary.

Dispatch is about to need a kind of fact that the family capabilities
(`pick`, `pack`, `replenish`, ...) cannot express: whether the station in
front of a task can physically do it. Whether an aisle needs a step ladder or a
lift, whether the load is a pallet, and which kind of truck the associate is
standing on are not properties of a path. Two paths in the same family can need
different equipment from one task to the next, depending on where the stock sits
and what unit is moved.

The existing match (the station's capability set must contain every required
capability) is already the right mechanism: if those facts are expressed as
capabilities, nothing in the match has to change. What is missing is an agreed
place where the names are written down, so that the contexts that produce them
and the contexts that read them cannot drift into near-duplicates
(`ladder`, `STEP`, `needs-step`).

What the code does and does not enforce today, verified on `develop`:

- `requiredCapabilities` is validated only as non-empty
  (`processpath.ErrNoRequiredCapabilities`, answered as the final problem
  `no-required-capabilities`). Each entry is an opaque string.
- The OpenAPI sentence "does not own or validate this vocabulary" is about the
  product attributes used in eligibility (`requiredProductAttributes`,
  `excludedProductAttributes`), not about capabilities.
- ADR 0008 keeps equipment-tier (WCS) work out of the catalogue of paths. It
  does not forbid capability strings that name manual equipment a person
  operates.

## Decision

1. **Three namespaces are reserved.** A capability whose text starts with one of
   these prefixes belongs to the equipment-aware vocabulary; the prefix is
   case-sensitive and the match everywhere stays exact string equality.
   - `access:<class>`: how a person must reach the stock. The classes are
     `FLOOR`, `STEP`, `LIFT_LOW`, `LIFT_HIGH` and `VNA`. `access:FLOOR` is the
     baseline and is **never required**: it describes what every station can do,
     so requiring it would exclude nothing and would only add noise.
   - `hu:<unit>`: the handling unit being moved. The one value in this
     decision is `hu:pallet`; further values are added by amending this ADR.
   - `equip:<type code>`: a piece of manual equipment, by the equipment type
     code the equipment owner publishes. This service treats the code as
     opaque and does not list the codes.
2. **Who may produce them.**
   - `access:` and `hu:` are **derived per task** by the context that dispatches
     the work (`fulfillment-execution`), from facts the layout context
     publishes (the access class of the aisle, the unit of the move). They are
     never written onto a process path: a path is a family, not a location.
   - All three families may be **granted** to a station by equipment types: a
     type declares the capabilities its holder gains while signed on to a unit
     of that type (for example a truck type grants `access:LIFT_LOW`,
     `hu:pallet` and its own `equip:<type code>`).
   - A **path keeps exactly one family capability** (`pick`, `replenish`, ...)
     as today. A path may still list a namespaced capability literally; that is
     a static per-path requirement, harmless and meaningful, but it is the
     exception and not how the vocabulary is meant to be used.
3. **This service does not validate or enforce the prefixes.** `DefinePath` and
   `RevisePath` keep accepting any non-empty capability strings. There is no
   `reserved-capability-namespace` problem, no check that an `access:` value is
   one of the five classes, no check that an `equip:` code exists. The reasons:
   - A path that requires `access:LIFT_HIGH` or `equip:<code>` directly is only a
     static requirement; it cannot break dispatch.
   - Validation would add a problem type and so a replay class (ADR 0043, a
     final answer that clients must not retry), and would change the published
     OpenAPI, for no gain while no catalogue entry uses the prefixes.
   - This service has no list of equipment type codes and, by the rule that it
     never calls another context, cannot get one. Checking `equip:` codes here
     would mean copying a list it does not own.
4. **The cost of decision 3 is accepted, and written down.** A misspelled
   namespaced capability on a path (`acess:LIFT_HIGH`, `equip:`, `hu:Pallet`) is
   stored and published like any other string. A path that requires it can then
   never be satisfied, and its work waits without a clear reason. Operators
   are the only guard, and the capabilities in the catalogue are visible in
   every read. The decision is revisited if a catalogue entry ever collides with
   the namespaces, or if a misspelling reaches a live site (a validation then
   needs its own ADR, a new final problem type and the OpenAPI change).
5. **Automation and WCS-tier vocabulary are excluded.** The namespaces name
   what a person, on a manual unit, can do. Autonomous mobile robots stay with
   `amr-fleet-control` and conveyor, sorter and other WCS-tier equipment stays
   behind the `fulfillment-execution` equipment command port; neither gets a
   namespace, a type code or a grant here. This keeps the boundary of ADR 0008
   intact: no automation vocabulary enters the one place that decides which
   capabilities a path needs.

## Consequences

- The three reserved prefixes are the single written reference for every
  context that produces or reads equipment-aware capabilities. A new class or
  unit value, or a fourth namespace, is an amendment to this ADR before it is
  used anywhere.
- Nothing changes at runtime: no migration, no event, no OpenAPI diff, no
  generated reference to regenerate, no change to the published catalogue or to
  any consumer. A catalogue that never uses the prefixes behaves exactly as it
  does today.
- The domain-model rule and the ubiquitous-language page state the reservation
  next to the definition of `Capability`.
- Consumers keep matching on exact strings. A consumer that lower-cases or
  trims a capability would break the namespaces and is wrong, not this service.

## Out of scope

- Validating, normalising or listing capability strings in `DefinePath` and
  `RevisePath`.
- Deriving the namespaced capabilities, granting them, or enforcing them at
  dispatch; those belong to the contexts named in decision 2.
- Any capability for robots, conveyors or other WCS-tier equipment.
- Changing the family capabilities of the existing paths.
