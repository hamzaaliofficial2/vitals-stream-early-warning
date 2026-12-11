# 0002: Default watermark 60 min, chosen from clinical staleness, not from state size

## Status
Accepted

## Context
The watermark decides how late a reading may arrive and still change a patient's score. It also bounds the state stores. We swept 0, 15, 60 and 240 minutes over the full stream (`reports/bench.json`, `watermark_sweep`).

| watermark | late readings dropped | recall vs best case | dedupe state |
|---|---|---|---|
| 0 | 3,593 | 0.9980 | 49k rows |
| 60 | 2,544 | 0.9985 | 49k rows |
| 240 | 426 | 0.9995 | 57k rows |

Two findings changed the question:

1. Alert accuracy barely depends on the watermark. Inside a micro-batch, readings are applied in event-time order, so most lateness is absorbed before the watermark is consulted.
2. State cost is not a constraint either. Per-patient state is one row per patient on the unit (about 750 here), and dedupe state grows only 16% from 60 to 240 min.

## Decision
Default to 60 minutes. The reason is clinical, not technical.

- NEWS2 cardiorespiratory parameters go stale after 2 h. A reading that shows up 3 hours late describes a patient who has since been re-observed.
- The alert it would raise is retrospective. An urgent page about a 3-hour-old SpO2 is noise to a nurse who has newer numbers.
- Buffered devices are a device-management problem. They are surfaced through `quarantine` and dropped-row metrics, not absorbed silently.

## Consequences
- 60 min gives up 0.1% of achievable alerts compared with 240 min. Those alerts come almost entirely from devices that held readings for 1–3 hours.
- For a *retrospective audit* (for example "did we miss deteriorations last night?"), run the same job with `--watermark 240`, or the batch reference engine, over the same topic.
- If a hospital's devices buffer longer as a matter of routine, re-run the sweep with their measured delay distribution before changing this default.
