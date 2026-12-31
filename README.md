# Catchuparr


<p align="center">
  <img src="docs/assets/catchuparr-icon-256.png" width="128" height="128" alt="Catchuparr logo">
</p>

Catchuparr adds a local rolling catch-up archive and start-over playback to
[Dispatcharr](https://github.com/Dispatcharr/Dispatcharr). It records selected
channels to a shared local archive and provides authenticated M3U/XMLTV links.
It also records individual programmes by EPG title (show rules), includes
guarded native XC playback hooks and can reuse a compatible live connection
while recording.

Dispatcharr remains responsible for live streams, EPG data, users, channel
permissions and provider assignments. Catchuparr does not create source
assignments, cloud storage or a transcoding service.

> [!WARNING]
> **Early software.** Catchuparr is still young and hooks deeply into
> Dispatcharr's live streams, workers and Redis state. Back up your Dispatcharr
> instance (database and `/data`) before installing or updating the plugin, or
> try it first in a separate test environment. Keep the previous plugin ZIP so
> you can roll back.

> [!NOTE]
> **AI-assisted development.** Catchuparr is developed with the help of AI
> coding assistants. Every change is reviewed, tested in CI against a real
> Dispatcharr instance and verified in an isolated test environment before it
> is released, but you should still review it like any third-party plugin.

## Version and compatibility

- The current release is **0.10.0**. Every release is gated by unit, package and
  native Dispatcharr AIO CI. See the [changelog](CHANGELOG.md) and the
  [validation record](docs/validation.md).
- The minimum supported Dispatcharr version is **0.33.0**. The compatibility
  guard accepts well-formed versions at or above that minimum. Native CI covers
  the pinned 0.33.0 and 0.34.0 images. API-specific guards still fail closed when the
  expected Dispatcharr interfaces do not match.
- The primary playback path is authenticated M3U/XMLTV with local HLS playback
  using MPEG-TS segments. Native XC is guarded; acceptance with a particular
  playback client is not established here.
- Playback checks the active Dispatcharr user, channel access, catch-up
  permission and existing stream/session limits. Seeking follows indexed
  segment boundaries; it is not frame-accurate. Native XC archive playback
  applies Dispatcharr's Output Profiles; local HLS playback always delivers the
  recorded tracks (see [Output Profiles](#output-profiles)).

## Install or update

Back up Dispatcharr first (see the warning above): Dispatcharr's built-in
backup covers its database; also keep a copy of `/data/plugins` and the previous
plugin ZIP.

1. Download `catchuparr-<version>.zip` and `SHA256SUMS` from a GitHub release
   and check the archive with `sha256sum -c SHA256SUMS`.
2. In Dispatcharr's Plugins page, import the ZIP and choose its update or
   overwrite option when replacing an existing installation.
3. Follow Dispatcharr's restart or reload prompt so web and worker processes
   load the same version.
4. Configure the plugin, then use **Validate configuration** and **Apply
   configuration**.

The ZIP contains a `catchuparr/` package with `plugin.json`, `plugin.py` and
`logo.png`. Dispatcharr documents `logo.png` beside the plugin entry point as
its optional plugin-card logo; the manifest has no separate icon field. Do not
upload an individual Python file. See [Dispatcharr's plugin guide](https://github.com/Dispatcharr/Dispatcharr/blob/main/Plugins.md).

When upgrading from a version before the 0.2.1 YAML configuration, Catchuparr
clears the obsolete channel selection and requires a fresh Validate and Apply.
This legacy reset preserves the archive, recordings, general storage settings
and playback credentials.

## Settings overview

Plugin settings are edited in Dispatcharr. **Apply configuration** validates
and activates the complete settings draft as one generation. Editing or saving
a draft alone does not change active recording policy. Pause and Resume are
immediate operational actions.

| Setting | What it controls |
| --- | --- |
| **Channel and source filter (YAML)** | Channel selection, show rules, assigned M3U source include/exclude and priority, schedule, timezone and delayed-source handover. Blank YAML selects no channels. |
| **Share existing live connections** | Optional global reuse of compatible existing viewer connections on all selected channels. Disabled by default. |
| **Try to synchronize before switching streams** | Optional, bounded overlap check when switching to a viewer or returning to a dedicated source. Enabled by default. |
| **Live stability delay** | How long an ordinary viewer must have been watching before a recorder borrows the connection. A recorder without a working source of its own attaches at once. |
| **Return delay after last viewer leaves** | Grace before returning to an allowed source. |
| **Minimum interval between switches** | Cooldown applied to later source switches. |
| **Archive path** | Local writable storage shared by Dispatcharr web and worker processes. Default: `/data/catchuparr`. |
| **Retention (hours)** | Archive retention from 1 to 720 hours. |
| **Storage limit (GiB)** | Archive size limit from 1 to 10240 GiB. |
| **User ID for new M3U token** | Existing Dispatcharr user to bind to a newly created token. |
| **Public base URL for token links** | Absolute reachable HTTP(S) origin, optionally with a path prefix. No credentials, query or fragment. |
| **Recording enabled** | Global recording state activated by Apply. Pause and Resume act immediately. |
| **Catchuparr log level** | Catchuparr-only `DEBUG`, `INFO`, `WARNING` or `ERROR` logging. |
| **Show archive playback in Stats** | Adds active Catchuparr archive viewers to native Timeshift Stats; enabled by default. |
| **Hide recorders in Stats** | Hides only positively identified Catchuparr recorder clients in live details; enabled by default. |
| **Add Catchuparr catch-up to native output** | Optional native Dispatcharr M3U/XMLTV annotation and covered local guide history; disabled by default. |

## Select channels and assigned sources

The filter field accepts strict YAML version 1. Each rule selects channels with
exactly one of `numbers`, `names`, `groups` or `profile`. Use integers for
individual channel numbers and quoted strings for number ranges, for example
`numbers: [100, "102-105"]`. Names and group names must match Dispatcharr. A
named profile resolves to its enabled members.

The outer `profile` limits which channels can be selected; it does not select
channels by itself. Blank YAML and a document with no rules select nothing. To
select every eligible channel, add an explicit `channels: {profile: all}` rule.
Each selector must resolve to eligible channels. Overlapping direct channel
rules and overlapping named profile rules are rejected. Direct rules by number
or name can override a named-profile rule regardless of YAML order; groups do
not act as profile exceptions.

```yaml
version: 1
profile: all
rules:
  - channels:
      profile: all
    m3u:
      exclude: ["Synthetic Backup Source"]
```

Source filters belong in a rule's `m3u:` mapping with `include`, `exclude` and
`priority`. The same keys directly on the rule are still accepted but report a
deprecation warning; one rule cannot mix both forms. `include` and `exclude`
refer only to exact M3U source names already assigned to a channel, and cannot
appear together. `exclude: []` leaves all assigned
sources eligible. An omitted filter inherits from a matching profile rule,
then from a `profile: all` rule. An explicit filter replaces the inherited one.

A `priority` map ranks allowed source names: higher integer scores are tried
first; unlisted sources have score zero; ties retain Dispatcharr stream order.
An omitted map inherits. An explicit map replaces the whole inherited map, and
`priority: {}` clears inherited priorities. A source filter cannot add an
assignment or make a disallowed source eligible. Filtered or prioritized
recording may need a separate provider slot.

### Named-profile inheritance

A named `channels.profile` rule can provide the base filter, priority and
schedule for enabled members. A direct number or name rule can override those
values in either YAML order. The outer profile remains an eligibility scope.

```yaml
version: 1
profile: all
rules:
  - channels:
      profile: "Synthetic Profile All"
    m3u:
      exclude: ["Synthetic Source B"]
      priority:
        "Synthetic Source A": 20
    schedule:
      daily:
        - start: "08:00"
          end: "18:00"
  - channels:
      names: ["Synthetic Channel A"]
    m3u:
      include: ["Synthetic Source B"]
      priority:
        "Synthetic Source B": 50
    schedule_mode: override_days
    schedule:
      weekdays:
        - start: "18:00"
          end: "22:00"
      sunday: []
```

A rule schedule uses `schedule_mode: replace` by default and replaces the whole
week; unspecified days are off. `schedule_mode: override_days` changes only the
specified days after group expansion and inherits the rest. An explicitly empty
day is off. A rule with `schedule_mode` must contain a schedule. Validate
previews show the resolved filter, priority and schedule origins; Apply stores
those resolved values.

## Recording schedules

Omit the global or rule schedule for continuous recording. A schedule can use
`daily`, `weekdays`, `weekend` and explicit weekday names. More-specific day
entries take precedence: explicit weekday, then group, then `daily`. A rule's
schedule replaces the global week unless `override_days` is selected.

```yaml
version: 1
profile: all
timezone: Etc/UTC
schedule:
  weekdays:
    - start: "18:00"
      end: "23:00"
  weekend:
    - start: "10:00"
      end: "13:00"
rules:
  - channels:
      numbers: [100]
    schedule_mode: override_days
    schedule:
      friday:
        - start: "19:00"
          end: "23:30"
      sunday: []
```

Intervals use local wall-clock time, have exclusive end times, and may cross
midnight. `24:00` is valid only as an end time. An overnight interval belongs to
its start day. Overlapping or adjacent windows are merged. During a daylight
saving repeated hour, the matching local time can occur twice; a skipped time
in a DST gap does not occur. Timezone resolution is a valid YAML `timezone`,
then a valid container `TZ`, then the detectable system timezone. Apply stores
the resolved timezone.

The YAML parser rejects unknown and duplicate fields, tags, anchors, aliases
and merges. Input is limited to 64 KiB and 256 rules. Validation errors name the
field and line without echoing the full YAML document.

## Record programmes by title (show rules)

A `shows:` rule records every EPG programme whose title, sub-title or
description matches, on the channels it covers, independent of the weekly
schedule. A channel with its own `channels:` rule keeps that rule's schedule and
source filter; the show windows only add recording time.

```yaml
version: 1
timezone: Etc/UTC
rules:
  - shows:
      name: Synthetic magazine
      match:
        title:
          starts_with: "Synthetic Magazine"
      channels:
        include:
          names: ["Synthetic Channel A"]
      include_previous:
        min: 10
        max: 30
      include_next: true
      padding:
        before: 2
        after: 5
    m3u:
      include: ["Synthetic Source A"]
```

- Text operators `equals`, `starts_with`, `ends_with`, `contains`, `wildcard`
  and `regex` combine with `any`, `all` and `not`; `min_minutes`, `max_minutes`
  and `case_sensitive` refine a match, and a rule `schedule` restricts which
  start times count.
- `include_previous` and `include_next` (0.8.2) also record the programme
  directly before or after a match: a neighbour shorter than `min` brings
  exactly one more programme, and `max` caps the whole extra time. Padding
  applies to the outer ends.
- A planner computes the recording windows every minute and stores them next
  to the archive. Overlapping windows merge; a running window is never
  shortened by a guide refresh, and a stopped planner only keeps planned
  windows from being cut off.
- **Validate configuration** counts the upcoming matching programmes,
  **Today's shows schedule** lists the planned shows of the day and
  **Current recordings** names the show a running window records for.

The complete rules are in [docs/shows.md](docs/shows.md).

## Smart live connection sharing

Sharing is disabled by default. It uses one global setting and applies only to
channels selected by the source filter. It can reuse a
healthy, compatible native live connection that already has an ordinary viewer,
even when that viewer's assigned source is outside a recorder's `include`
list. This reuses that viewer's stream; it does not open a new connection to an
excluded source. If no reusable viewer connection exists, recording uses only
sources allowed by the filter. If none is allowed, the recorder waits paused.

The feature checks the existing Dispatcharr owner, assignment, account,
profile, input compatibility, worker heartbeat and published media. It attaches
an owned reader to that worker's published MPEG-TS buffer; it does not
initialize or reserve another upstream stream. A viewer must have been watching
for the live stability delay, counted from when it connected, before the
recorder borrows its connection; a viewer who only zaps through a channel never
triggers a borrow, while a recorder that starts next to a viewer who has been
watching longer borrows at once. Only a recorder without a working source of
its own (paused, failed or without an available dedicated source) attaches
immediately. Later switches also respect the minimum interval; viewer churn
does not reset stability for the same native connection. The default delays are 5 seconds for live
stability, 30 seconds after the last ordinary viewer leaves, and 60 seconds
between later switches. Each delay accepts an integer from 0 through 3600.
Zero disables that delay. Apply sharing settings together with the filter and
other settings.

Upgrades migrate uniform settings from the prior per-channel configuration.
If those channel values conflict, Validate and Apply report the conflict and
leave the current configuration active. Choose the global values and enable
**Confirm global sharing settings migration** to resolve it. New active
snapshots store only the global sharing settings.

After a borrow, the recorder waits until both the last-viewer grace and the
remaining minimum switch interval have elapsed, then returns to an allowed
source. If none is available, it stays paused. Explicit Stop, invalidated
authority and recorder failure take the cleanup path without waiting for normal
viewer cooldowns. A switch marks the new muxer with a segment discontinuity.
The recorder's channel fence remains in force.

**Try to synchronize before switching streams** is on by default and can be
applied with the other settings. When enabled, a running dedicated recorder may
briefly stage its already-authorized viewer input and compare encoded
audio/video packets with the archived tail. If the tail is found, the staged
reader continues at the next keyframe after it, cut on whole transport packets
so that no picture is archived twice, without reopening the input. Subtitle tracks may differ
between the sources and are not covered by the audio/video proof. On return,
the borrowed client is cleaned up first, then the new dedicated reader is
compared with the archived tail; no simultaneous provider reader is opened for
this comparison.
Without a match, the same reader continues with its captured media; an overlap
with the archive is trimmed whenever the archive tail can still be found in
it. A failed
borrow uses the normal fast recovery path. A match is not always available,
and this option does not promise gapless recordings.

### Providers with a delayed stream

Two M3U sources that carry the same channel can differ in latency by a minute or
more. Switching between them then repeats part of the programme (the new source
is behind) or skips it (the new source is ahead). Catchuparr compares the audio
of the new input with the archive and removes a repeat. To close a gap, name the
delayed sources in the YAML:

```yaml
version: 1
handover:
  delayed_sources:
    - Synthetic Delayed Source
  max_overlap_seconds: 90
rules:
  - channels: {profile: all}
```

When a recording on a listed source hands over to a viewer's source that is not
listed, the old input keeps recording beside the new one, for at most
`max_overlap_seconds` (10 to 120, default 90), until the archive reaches the
programme at which the new input began. The archive is then joined without a gap
or repeat. Both inputs use a provider connection while they overlap. If no join
is found in time, the handover continues as before. The comparison needs
varying audio and an overlap of about five seconds or more.

The same section covers the way back. When a borrowed viewer stream on a listed
source returns to a dedicated source that is not listed, a private reader opens
on the viewer's channel shortly before the return. It continues the archive at
an exact packet boundary and keeps recording the delayed stream after the
viewer reader is released, until the dedicated source has joined it by audio.
The viewer's provider connection then stays open for at most
`max_overlap_seconds` plus about a minute after the return. This needs
**Synchronize before switch**. Any failure returns exactly as before; a viewer
who starts watching during this time is borrowed once the return completes. The
private reader needs at least 8 seconds of viewer-return grace to open before
the return; with a shorter `last_viewer_return_seconds` (and minimum switch
interval) the return runs as before, without it.

Borrowing a viewer stream that runs behind the dedicated source first repeats
programme the archive already holds; those seconds are discarded. If the viewer
leaves within that time, the programme between the borrow and the return is not
recorded.

The [0.6.1 candidate notes](docs/candidate-0.6.1.md) retain the historical
settings and migration details; the stability rule above replaced their
immediate initial attach in 0.8.1. Synthetic tests do not establish acceptance
by every real player.

## Continuous catch-up playback

Catch-up playback can continue across programme boundaries using the same
authenticated archive session. M3U/XMLTV HLS playback does not require later
EPG rows and can append newly indexed segments for up to 24 hours from the
requested start. Normalized XC playback maps available indexed TS segments
within the Dispatcharr duration limit, skipping missing archive time without
inventing media. Raw TS playback stops at a real gap. At the current edge XC
waits no longer than 125 seconds for a next segment. That bound covers
the recorder's 120-second media-idle timeout plus five seconds for indexing
and finalization; a missing recorder lease closes XC follow mode promptly.
HLS uses the same 125-second edge window and recorder lease, with a 24-hour
session bound. A native catch-up link without its own `duration` or `utcend`
continues past the end of its guide entry through the archive; only a range the
client bounds itself stays closed. Synthetic coverage does not replace
real-player acceptance.

## Access tokens and playback

1. Set **User ID for new M3U token** to an existing Dispatcharr user.
2. Set **Public base URL for token links** to the URL playback clients can
   reach. Behind a reverse proxy, preserve the trusted external origin and any
   path prefix.
3. Apply settings, then run **Create M3U/XMLTV access token**.
4. Copy the M3U and XMLTV URLs from the action result. Treat both URLs and the
   token as bearer credentials; do not paste them in issue reports or logs.

Routes are `/catchuparr/m3u` and `/catchuparr/xmltv`. A token can be supplied as
`X-Catchuparr-Token` or in the `access_token`/`token` query parameter. The
associated Dispatcharr user must still be active. Playback additionally checks
that user's channel access, catch-up permission and session limits. A token
creation action makes a new token; there is no token-revoke button in the
current UI.

M3U output provides live channels and adds catch-up metadata where local
indexed segments and user permissions allow it. The plugin M3U's archived
playback uses local HLS MPEG-TS segments. XMLTV combines the provider guide
with complete, covered local programme history; current and future guide data
is retained. Playback of an archived programme requires matching EPG bounds.
M3U catch-up duration is expressed in seconds and capped at 24 hours. Seeking
uses segment boundaries, so it is not frame-accurate.

### Native Dispatcharr M3U/XMLTV output

**Add Catchuparr catch-up to native output** is off by default. When enabled and
applied, eligible native M3U channels keep their live URLs and metadata; local
catch-up metadata is added only for selected channels with indexed archive
segments and user catch-up permission. Native XMLTV retains current/future and
other-channel provider history while merging complete covered local programme
history for eligible selected channels. If Catchuparr cannot authorize or
produce the local response, it does not replace the native provider response.

### Native XC

Catchuparr includes guarded native XC hooks for archive programme selection and
segment delivery. XC request duration is interpreted in minutes. Provider
history for other channels is retained. Native server checks do not establish
acceptance by every XC client. Test program selection, start-over, seeking and
programme changes in the intended client before relying on this path.

### Output Profiles

Native XC archive playback of local recordings uses the same Dispatcharr Output
Profile as live playback: the `output_profile` parameter of the request, or
otherwise the output profile set for the user. An explicit but unknown or
inactive profile disables the user's default, as it does live. The archive URLs
in a native XC playlist requested with `output_profile` carry the same profile.
Without a profile the recorded MPEG-TS bytes are delivered unchanged.

- Each archive viewer with a profile runs its own process of the profile
  command, because viewers are at different positions. It runs as fast as the
  client reads and ends with the connection.
- Converted output has no fixed size, so the response carries neither
  `Content-Length` nor byte ranges (`Accept-Ranges: none`). A `Range` header is
  ignored and the answer is a complete `200` response from the requested time.
  Clients seek by requesting a new start time. `HEAD` returns the headers
  without starting the command.
- When the archive continues with other audio or video tracks, the command is
  restarted at that point and the output clock continues.
- If the command cannot be started or ends without output, the request fails
  with status 503 and the log names the profile and the command's last messages.
- Local HLS playback (Catchuparr's own M3U and the native M3U output
  integration) does not apply a profile. Its segments are separate cacheable
  files with byte ranges; converting them one by one would leave audible gaps
  between segments.

## Stats and archive status

- **Show archive playback in Stats** displays active archive viewers in native
  Timeshift Stats. IDs are opaque and stable across seeks and session refreshes.
  The view uses successful playback requests and a 180-second heartbeat expiry;
  it does not prove that video is displayed or report an unobserved pause or
  position.
- An administrator can stop a displayed archive viewer. That action revokes
  its local playback lease; it does not stop a live channel or recorder.
- **Hide recorders in Stats** hides only positively identified Catchuparr
  recorder clients from live details. It does not change provider reservations
  or the live stream.
- **Archive status** reports selected-channel running counts, archive storage
  and the age of the oldest indexed footage. That age is not continuous
  coverage or recorded duration.

## Actions

The buttons are colored by what they do: blue buttons only show information,
teal ones check or activate the configuration, orange ones intervene in running
recorders, red pauses and green resumes recording, and violet creates
credentials. Every action that changes recording (Apply, Reconcile, Reattach,
Pause and Resume) asks for confirmation first.

| Action | Use |
| --- | --- |
| **Current recordings** | Show the recorder and source state of the channels scheduled now, including the show a running show window records for. |
| **Today's channel schedule** | Show today's recording windows from the channel schedules. |
| **Today's shows schedule** | Show today's programmes planned by the show rules. |
| **Archive status** | Show recorder state, selected/running counts, oldest indexed footage age and storage use. |
| **Validate configuration** | Check the complete draft and preview resolved channels, sources, priorities, schedules and the number of upcoming show matches without applying it. |
| **Apply configuration** | Validate and activate the full draft as one generation. |
| **Reconcile recorders** | Queue reconciliation against the current applied configuration. |
| **Reattach to preferred sources** | Ask each running dedicated recorder that records from a fallback source to try its best ranked source again. Recorders attached to a viewer are not changed. |
| **Pause recording** | Immediately pause recorder activity and fence stale queued starts. |
| **Resume recording** | Re-enable recording according to the applied configuration and schedule. |
| **Create M3U/XMLTV access token** | Create a token for the configured existing user and return both links. |

The green toast of an action only summarises its result, for example
`Current recordings: 12 channels, 1 with problems. Details in 2 toasts.`; the
rows follow in numbered blue toasts (`Catchuparr – Status 1/2`) that stay within
Dispatcharr's notification height and are marked as read. They arrive in
order. Current recordings shows only channels scheduled now and uses the first
word of the validated M3U profile name. Today's channel schedule groups channels
with identical windows into one `period › channels` row; Today's shows schedule
lists `start–end title › channels` rows. Validate pushes no detail toasts; its
summary counts the upcoming show matches. All actions keep their structured
channel and summary fields for callers that need the full details.

## Troubleshooting

- **No channels record:** confirm the YAML has a matching selector, validate and
  Apply it, check recording enabled and Pause state, then review schedule and
  source eligibility.
- **No source can be selected:** check exact assigned source names and channel
  assignments in Dispatcharr. Catchuparr will not create assignments.
- **Filtered source cannot start:** a dedicated worker may need another
  provider slot. Check Dispatcharr's account/profile capacity.
- **A recorder stays on a fallback source:** when the best ranked source of a
  channel fails, its recorder moves to the next one and stays there.
  **Current recordings** marks such a channel `[ok, fallback]`. Once the best
  source works again, press **Reattach to preferred sources**. The recorder
  ends its fallback input and starts the best source with a 20-second startup
  limit; if that source still delivers nothing, it continues with the next
  source. The switch is not synchronized, so the archive gets a short gap of
  about the source's startup time, or up to about 20 seconds plus the
  fallback's restart when the attempt fails.
- **Sharing stays idle:** confirm it is enabled for a selected channel and that
  an ordinary viewer is using a healthy, compatible assigned stream. Sharing
  never starts a source outside the allowed set.
- **`sharing_authority_stale` in the log:** a channel's assigned streams,
  accounts or profiles changed after the last Apply. The channel keeps
  recording from a dedicated source without sharing; Apply restores sharing.
  Reordering streams alone does not cause this. An M3U refresh that recreates
  a provider's streams with new IDs does. Catchuparr then also shows an admin
  warning, "connection sharing paused", in Dispatcharr's notification inbox
  that lists the affected channels, logs `sharing_sources_changed` once, and
  the **Status** action reports the count. The warning disappears after Apply.
- **A channel shows more provider connections than viewers and recorders:** a
  Dispatcharr web worker may have stopped responding while it still holds
  upstream connections. Its heartbeat key `live:worker:<host>:<pid>:heartbeat`
  is then missing in Redis. Restarting that worker (or Dispatcharr) releases
  the connections; Catchuparr recorders recover on their own.
- **A show is not recorded:** run **Validate configuration** and check that the
  programme appears among the upcoming matches; it needs an EPG entry on a
  covered channel. Today's shows schedule lists the planned shows of the day.
  The planner runs every minute and plans the next 48 hours.
- **"flat include/exclude/priority is deprecated" warning:** move the rule's
  source filter under `m3u:`; the configuration keeps working until then.
- **Token links fail:** check the applied public URL, user ID, active user,
  channel permission, catch-up permission, stream limits and reverse-proxy path.
- **Archive plays without sound in a browser or web player:** the recording
  probably has AC-3 audio first. Give the Dispatcharr user an Output Profile
  with AAC audio and use native XC playback.
- **Archive playback answers 503 "Output profile could not be started":** the
  selected profile's command does not work for this recording. The log line
  `Output profile <id> exited` shows its last messages.
- **History is missing:** verify local recording coverage, retention, selected
  channels and EPG programme bounds. Incomplete coverage is not advertised as
  a full historical programme.
- **Native XC does not play:** validate against the actual client's programme,
  duration and seeking behavior; native server tests alone are not player
  acceptance.

## Development checks

The repository uses synthetic media and strict native hook checks. Changes
follow the [change workflow](docs/development.md#change-workflow): focused
tests and `ruff check .` locally, the full suite in GitHub CI. The available
gates are:

```sh
python3 -m unittest discover -s tests -q
python3 -m compileall -q catchuparr scripts tests
ruff check .
python3 scripts/build_plugin.py
```

Pull requests run the core Dispatcharr AIO suite on 0.33.0 and 0.34.0; release CI requires
the full suite (label `full-aio`), including its executed native playback step.
See [CI and release evidence](docs/ci-workflow.md). The synthetic AIO checks include
ordinary-viewer retention, first-viewer borrowing, cooldown timing, Stop and
Apply revocation, restart recovery, exact client cleanup, source switching,
and retryable acknowledgements.
The synthetic server checks do not establish real-player acceptance.

See the [changelog](CHANGELOG.md), [release roadmap](docs/roadmap.md),
[validation record](docs/validation.md) and
[development guide](docs/development.md).
