# Changelog

Changes are listed from version 0.2.0 onward. Versions 0.2.0 through 0.3.1
were development candidates and were not published as GitHub releases. They are
included here to explain the feature history leading to 0.4.0.

## [0.10.0] - 2026-12-31

Output Profiles for archive playback.

### Added

- Native XC archive playback of local recordings now applies Dispatcharr's
  Output Profiles, selected as in live playback: the request's
  `output_profile` parameter, otherwise the user's output profile. A web player
  that needs AAC audio can now also play recordings with AC-3 audio. Requests
  without a profile still receive the recorded data unchanged, including byte
  ranges.
- The archive URLs in a native XC playlist requested with `output_profile`
  carry that profile, like its live URLs.

### Notes

- Converted archive responses have no `Content-Length` and ignore `Range`;
  clients seek by requesting a new start time. If the profile's command does
  not work, the request fails with status 503.
- Local HLS archive playback still delivers the recorded tracks and does not
  apply Output Profiles.

## [0.9.5] - 2026-12-13

Makes a silent loss of connection sharing visible.

### Added

- Catchuparr now recognizes channels whose sources changed after the last
  Apply, for example because an M3U refresh recreated their streams with new
  IDs. Such channels keep recording but stop sharing their recorder connection
  with viewers until the next Apply. While this lasts, an admin warning in
  Dispatcharr's notification inbox names the affected channels and the remedy,
  the log records `sharing_sources_changed` once, and the `status` action
  reports the count. The warning is retired automatically after Apply
  restores sharing.

## [0.9.4] - 2026-11-17

Fixes a startup deadlock.

### Fixed

- Dispatcharr's web workers could hang at startup and stop answering: under
  uWSGI with gevent a blocking file lock stopped the whole worker, including
  the greenlet that already held the lock. Catchuparr's configuration and
  playback locks now wait cooperatively.

## [0.9.3] - 2026-11-17

Global defaults for show rules.

### Added

- Top-level `default_show_padding`, `default_show_include_previous` and
  `default_show_include_next` set `padding`, `include_previous` and
  `include_next` for every shows rule that does not set them itself. A rule
  value, including `false`, always wins; `channels` rules are not affected.

## [0.9.2] - 2026-11-17

Compatibility with Dispatcharr 0.34.0.

### Changed

- Native CI and release evidence now cover Dispatcharr 0.34.0 in addition to
  0.33.0 (both versions, media and failover). The minimum supported version is
  still 0.33.0.

### Fixed

- Dispatcharr 0.34.0 compatibility: that image has no `TZ`, no `/etc/timezone`
  and ships `/etc/localtime` as a plain UTC copy instead of a symlink, so rule
  files without an explicit `timezone` were rejected. A `/etc/localtime` that is
  byte-identical to the installed UTC zone is now recognised as `Etc/UTC`; other
  zones are still never guessed.
- Dispatcharr 0.34.0 exposes the TS stream route for GET and HEAD. The recorder
  compatibility check now accepts HEAD in addition to GET; other methods are
  still rejected.
- Test and probe ffmpeg calls use `-fps_mode passthrough` where available,
  because ffmpeg 9 in 0.34.0 no longer accepts `-vsync`.
- Connection sharing no longer rejects the Redis pool of Dispatcharr 0.34.0.
  Its redis-py 8 adds internal pool bookkeeping options; they are treated as
  tuning and do not enter the backend identity.

## [0.9.1] - 2026-11-14

### Changed

- The `sync_handover_fallback` log event names its cause as `reason=`:
  `start_failed` (the new input could not be started), `limits` (the staged
  input exceeded its size or time limits), `old_input_ended`, `new_input_ended`,
  `timeout` (no overlap found within the allowed time), `archive_changed` or
  `error`. Recording behavior is unchanged.

## [0.9.0] - 2026-11-05

0.9.0 includes the Reattach action prepared as 0.8.4, which was not published
on its own.

### Added

- **Today's shows schedule** action: today's programmes planned by the show
  rules as `start–end title › channels` rows; `shows` in each channel row
  carries title, rule, times and `status` (`past`, `current`, `upcoming`).
- **Reattach to preferred sources** action: every running dedicated recorder
  that records from a fallback source ends that input and starts its best
  ranked source again, with a 20-second startup limit. If the source still
  delivers nothing, the recorder continues with the next ranked source.
  Recorders attached to a viewer and recorders that are switching are not
  changed, and nothing happens while recording is paused. The switch is not
  synchronized and leaves a short gap in the archive.
- **Current recordings** marks a dedicated recorder on a fallback source as
  `[ok, fallback]` and reports `preferred_source` in its channel row.
- Log events `recorder_reattach_requested`, `recorder_reattach_started`,
  `recorder_reattached` and `recorder_reattach_failed`.
- Apply, Reconcile, Reattach, Pause and Resume ask for confirmation before
  they run, and every action has a short description.

### Changed

- **Today's recording schedule** is now **Today's channel schedule** and shows
  only the windows of the channel schedules; the planned shows moved to the new
  shows schedule.
- **Validate configuration** no longer pushes detail toasts with the upcoming
  show matches. Its summary still counts them, and the result keeps
  `show_matches`.
- Buttons are colored by what they do: blue shows information, teal checks or
  activates the configuration, orange intervenes in running recorders, red
  pauses, green resumes and violet creates credentials. Actions of the same
  kind are listed together.
- CI runs the two long AIO phases, recorder media and failover, as parallel
  parts, which shortens a full run by about four minutes. Labels other than
  `full-aio` no longer start or cancel a run. The duplicate package test step,
  the compile step and the unused native parity runner were removed.

### Fixed

- Detail toasts of an action arrive in order. Dispatcharr sends each
  notification in its own greenlet, so pages sent back to back could overtake
  each other; they are now sent 0.4 seconds apart.

## [0.8.3] - 2026-11-04

### Changed

- Code comments, docstrings and the documentation use neutral wording; the
  plugin's behavior is unchanged from 0.8.2.
- The Dev egress tool takes the approved endpoint as `--source-ip` and
  `--source-port`, and the Dev compose file reads its host port from
  `DEV_BIND_PORT`.
- CI checks files, commit messages, pull request text and release notes for
  private setup details, and runs the native AIO probe only when product code
  or the probes change.

## [0.8.2] - 2026-11-04

### Added

- Show rules can include the neighbouring programmes: `include_previous` and
  `include_next` record the programme directly before or after a match, either
  whole (`true`) or with optional `min` and `max` minutes. A neighbour shorter
  than `min` brings exactly one more programme; `max` caps the whole extra time
  before the start or after the end. Padding applies to the outer ends. The
  validation preview shows the resulting recording span.

## [0.8.1] - Prerelease

### Fixed

- A viewer must stay on a channel for the configured live stability window
  before the recorder borrows its connection, also for the first borrow after
  a restart. Before, a viewer who zapped through a channel for under a second
  made the recorder give up its own connection and attach to a native channel
  that nobody watched any more, where it stayed for the minimum switch
  interval. A recorder without a working source of its own (paused, failed or
  without an available dedicated source) still attaches at once.

## [0.8.0] - Prerelease

### Added

- Show rules: a `shows:` rule records every EPG programme whose title,
  sub-title or description matches, plus optional padding, on the channels it
  covers. Text operators `equals`, `starts_with`, `ends_with`, `contains`,
  `wildcard` and `regex` combine with `any`, `all` and `not`; programme length
  can be bounded. A rule can nest `m3u` source filters and restrict matches
  with a `schedule`. See `docs/shows.md`.
- A planner computes the recording windows of all show rules every minute and
  stores them next to the archive. Overlapping or touching windows, also across
  rules, are recorded without interruption; a running window is never shortened
  by an EPG refresh, and a stopped planner or an unreadable EPG only keeps
  planned windows from being cut off.
- Validation lists the next matching programmes per channel with the rule that
  matched them. Today's schedule lists the planned shows of the day, and the
  current-recordings rows name the show a running window records for.

### Fixed

- Today's recording schedule includes the planned show windows of the day.

## [0.7.13] - Prerelease

### Fixed

- Native catch-up played to the end of the guide entry and then stopped with
  a 404; seeking ten seconds forward made it play on. The playlist for a
  catch-up link without its own duration or end was closed at the end of the
  programme, so the client had to ask again exactly at the boundary. Such a
  playlist now continues past the programme end through the archive, over any
  number of guide entries, up to the newest recorded media. Only a range that
  the client bounds itself with a real `duration` or `utcend` stays closed.
- A request a few seconds before the end of a guide entry was answered with
  404 ("no archived segments in requested range") although the archive
  covered it: a segment that reached past the requested end was dropped, and
  the segment spanning the boundary was the only one left. A segment that
  starts inside the range is now kept.

## [0.7.12] - Prerelease

### Fixed

- After an Apply, a recorder reopens the source it was recording from. Every
  Apply issues a new sharing authority, which supersedes the operation of each
  running recording; the recorder treated that like a failed source and moved
  on to the next, lower-ranked source. Such a source could refuse the
  connection and leave a gap of about half a minute until the recorder came
  back to its first source.
- These reopens are spread out like the restarts of 0.7.11: each channel
  keeps its running recording for its own stagger delay of up to 16 seconds,
  so an Apply no longer reopens every channel at the same moment.
- A recorder whose channel the applied configuration closes, pauses or
  disables stops at once. Since 0.7.11 it waited for its restart delay of up
  to 16 seconds, although no new recording follows.

## [0.7.11] - Prerelease

### Fixed

- An Apply no longer restarts every running recorder in the same moment. A
  recorder whose configuration became stale keeps recording for a stable
  per-channel delay of up to 16 seconds before it stops, and reconciliation
  starts new recorders 3 seconds apart. Stopping and opening many native
  channels on the same Dispatcharr workers at once had frozen a worker, which
  then kept provider connections open that belonged to no channel. Pause,
  disabled recording and a closing schedule still stop recorders at once.
- A recorder whose borrowed viewer reader vanished together with the
  Dispatcharr worker serving it no longer waits forever for that reader's
  cleanup. Once the reader's client and projection are proven absent, the
  recorder closes its own borrow episode under the same tombstone as startup
  recovery and returns to a dedicated source.
- FFmpeg ends an HTTP input that delivers no data for 60 seconds, so a frozen
  Dispatcharr worker cannot hold a recorder input open indefinitely.

## [0.7.10] - Prerelease

### Fixed

- Recorders start again after a recorder worker ended without stopping its
  FFmpeg inputs, for example after a crash. Such inputs kept their provider
  connections and private source readers open, so the previous sharing
  attempt could never be closed and no recorder of the affected channels could
  start until Dispatcharr was restarted. A recorder now stops these leftover
  inputs of its own channel as soon as it holds the channel's lease, removes
  their unpublished staging directories, completes the revocation the ended
  recorder never made, and waits up to 90 seconds for the previous attempt to
  close instead of failing; a fixed `recorder_orphans_reaped` event reports
  the count.
- Reordering a channel's streams in Dispatcharr no longer stops recording. The
  sharing authority binds which sources are assigned and usable, not their
  order. A real source change (a stream, account or profile added, removed,
  enabled or disabled) after the last Apply now affects only that channel: it
  records from a dedicated source without borrowing a viewer connection until
  the next Apply, and a fixed `sharing_authority_stale` error names the cause.
  Previously such a change stopped recording on every channel.
- A viewer who returns during the viewer-return grace and leaves again later
  gets a new private return reader, so this return is gap-free as well.

### Known limitations

- When a recorder borrows a viewer stream that runs behind its dedicated
  source, the borrowed stream first repeats programme the archive already
  holds; those seconds are discarded. If the viewer leaves within that time,
  the programme between the borrow and the return is not recorded.

## [0.7.9] - Prerelease

### Fixed

- Close the gap when a borrowed viewer stream on a delayed source returns to a
  faster dedicated source. With the `handover:` section, a private reader opens
  on the viewer's channel up to 20 seconds before the return deadline. After
  the deadline it continues the archive at an exact packet boundary, keeps
  recording the delayed stream after the borrowed reader's cleanup, and the
  dedicated source joins it by audio as in 0.7.8. The archive stays continuous
  and nothing is repeated. The private reader holds the viewer's provider
  connection for at most `max_overlap_seconds` plus 60 seconds after the return
  deadline; if no join is found in time, the return continues as before.
  Requires **Synchronize before switch**. If the private reader cannot open or
  join, the return runs as before; only the borrowed input's final partial
  segment (at most one segment) is then not kept.
- A recorder start removes a private reader that a stopped recorder process
  left behind.
- Log fixed `return_tail_opened`, `return_tail_joined` and
  `return_tail_closed` events and a `sharing_tail_cleanup_pending` error.

### Changed

- GitHub release notes contain only the released version's section of
  `CHANGELOG.md` instead of the whole file.

## [0.7.8] - Prerelease

### Fixed

- Remove a repeated stretch of programme when a recorder switches to a
  different provider whose stream runs behind the archived one. Packet hashes
  cannot match across providers, so the audio loudness of the new input is
  compared with the archive tail. A clear, unique match gives the number of
  seconds the new input already repeats; they are discarded and the next
  keyframe continues the archive, which stays continuous in programme time.
  Without a clear match the input is used unchanged. A provider that runs ahead
  cannot be repaired, because the skipped programme was never recorded.
- Log a fixed `source_offset_trimmed` event with the trimmed seconds.
- Close the gap left when the new input runs ahead of the old one. A new
  top-level `handover:` section in the YAML names the M3U sources whose streams
  are delayed (`delayed_sources`) and how long the old input may keep recording
  beside the new one (`max_overlap_seconds`, 10 to 120, default 90). When a
  delayed source hands over to a source that is not listed, the old input keeps
  recording until the archive reaches the programme at which the new input
  began; the audio comparison then finds the join, the archive stays continuous
  and nothing is skipped or repeated. If no join is found within the time, the
  handover continues as before. Both inputs use a provider connection while
  they overlap. Without the section nothing changes.

### Changed

- The green toast of the current-recordings and today's-schedule actions only
  summarises what follows, for example `Current recordings: 12 channels, 1 with
  problems. Details in 2 toasts.` or `Today's schedule: 9 channels in 3
  periods.`; a paused recorder is named first. All rows now appear in the blue
  `Catchuparr – Status 1/2` and `Catchuparr – Schedule` toasts. Results without
  rows stay a single green toast. If the push is unavailable, the green toast
  shows the rows as before and names how many were not shown.

### Verification and limitations

- Synthetic tests use audio of a stream delayed by 60 seconds and encoded
  differently from the archive, plus envelope matching edge cases (silence,
  periodic content, input ahead of the archive). The comparison needs audible,
  varying audio and a ~5 s or longer overlap; real-player acceptance is separate.
- The extended overlap applies to a delayed source handing over to a viewer's
  faster source. A return to a faster dedicated source after a borrow does not
  open a second connection and can still leave a gap.
- Unit tests cover the summary texts, the detail toasts and the fallback
  without a push. The toast layout itself is unchanged from 0.7.7.

## [0.7.7] - Prerelease

### Fixed

- Show each row of the current-recordings and today's-schedule action toasts
  on its own line. Rows are separated by a hanging run of ideographic spaces
  instead of estimated non-breaking-space padding, so the layout no longer
  depends on the toast font or width.
- Keep every toast within Dispatcharr's 200px notification height. Rows that do
  not fit are pushed as numbered admin-only follow-up toasts
  (`Catchuparr – Status 2/3`). They are marked as dismissed, so they do not add
  unread entries to the notification center. If the push is unavailable, the
  first toast names how many rows were not shown.
- Today's schedule groups channels with identical windows into one
  `period › channels` row, with all-day recordings first.

### Verification and limitations

- Unit tests cover line estimates, pagination, group splitting and follow-up
  delivery. Synthetic rows were rendered in Chromium and Firefox at
  Dispatcharr's toast dimensions: every page stayed within seven lines without
  horizontal overflow. WebKit was not tested.
- Follow-up toasts use Dispatcharr's blue system-notification style and close
  after ten seconds. The first toast keeps the action's green style.

## [0.7.6] - Prerelease

### Fixed

- Apply the one-second minimum to the final segment that closes when a recorder
  input ends or is stopped normally, not only before a handover. Such a stub
  could lack a track and was still archived at the end of a borrow.

### Verification and limitations

- A focused regression covers the ended-input case. Real-player acceptance is
  separate.

## [0.7.5] - Prerelease

### Fixed

- Do not publish a stub segment shorter than one second when an input is
  stopped or ends on its own before the next input takes over. Such a stub can
  lack a track and would add an audio-less segment to the archive. Segments of
  one second or more continue to be kept.

### Verification and limitations

- A focused regression covers the stub case. Real-player acceptance is separate.

## [0.7.4] - Prerelease

### Changed

- Resume a switched or returned recorder exactly after the archived tail. The
  last audio and video packets of the archive are located in the new input by
  packet hash, and the new segment is cut on whole transport packets at the
  following keyframe. Repeated pictures and audio frames at the switch are
  removed instead of being archived twice. At most one audio PES packet
  (a fraction of a second) may be omitted, never repeated.
- Apply the same trim when a staged input is adopted without a prior proof,
  for example because the previous input ended first. Staged segments that
  contain only archived media are discarded. If no overlap can be proven, the
  input is used unchanged and the switch remains a marked discontinuity.
- Support sources with several audio tracks. Further tracks resume at their own
  packet match or at the same instant as the first audio track. When only the
  audio of the new input overlaps the archive, all video is kept and just the
  audio overlap is trimmed.
- Publish the final closed segment of an input that is stopped or ended on its
  own before the next input takes over, unless a proven splice freezes the
  archive tail, and accept keyframes with leading pictures
  (open GOP) when the splice continues exactly after the archived tail.
- Enable "Try to synchronize before switching streams" by default for new
  configurations. Existing applied configurations keep their stored value.

### Verification and limitations

- Synthetic tests cover MPEG-2/MP2 and H.264 with B-frames/AAC, mid-GOP and
  missing tails, fully archived rows, and two live readers with different
  segment boundaries. They are not a claim of acceptance by every real player.
- A real gap in the archive is not hidden and no media is invented.

## [0.7.3] - Prerelease

### Fixed

- Keep an existing borrowed reader open across a short native buffering state.
  Pause publication while the native proof is unavailable and recheck the
  exact owner, source, client, recorder lease and authority before resuming.
  A new borrow still requires a ready native connection. Persistent buffering
  remains bounded and fails closed after three seconds.
- Preserve the attached status during a short buffering state when the exact
  borrowed grant, native owner, client and recorder lease are still current.
- Preserve the failure-recovery path after an allowed recorder resumes and
  after a failed opening is cleaned up. A fresh eligible viewer is retried
  without ordinary stability or switch cooldowns, while exact cleanup and
  current authority remain required. Ordinary viewer departures retain their
  configured return and switching delays.
- Allow the optional overlap proof to compare exact encoded audio and video
  when a source also contains subtitle tracks. Subtitle continuity is not
  implied, and the new muxer remains marked as a discontinuity.

### Verification and limitations

- Focused regression checks cover buffering recovery, exact failure cleanup,
  immediate retry despite configured cooldowns, subtitle-bearing media,
  changed identities, bounded failure and cancellation. Native Dispatcharr
  0.33.0 and package CI gate publication.
- Actual missing or stalled input cannot be reconstructed. Sustained buffering
  may still require a switch and can leave a gap in the archive.

## [0.7.2] - Prerelease

### Changed

- Detect viewer and source changes promptly while preserving configured
  stability, minimum-switch and last-viewer return delays. Wake a pending
  recorder switch immediately and retry exact cleanup at shorter intervals.
- Add an opt-in, bounded attempt to match encoded audio and video when a
  dedicated recorder switches to a viewer or returns to a dedicated source.
  Return still requires exact viewer cleanup first. Keep the same staged reader
  after a proven overlap, and otherwise use the normal switch.
- Require Dispatcharr 0.33.0 or newer. Native acceptance targets the pinned
  0.33.0 image and remains subject to interface capability checks.
- After a failed borrowed recording, retry a fresh eligible viewer once the
  exact previous registration has been cleaned up and all current authority,
  lease, catalog and single-use claim checks pass. Ordinary viewer departures
  retain their configured return and switching waits.
- Map HLS and XC transport clocks onto available media across independent
  recorder sessions. Skip missing archive time, preserve encoded audio/video
  and authenticated byte ranges, and retain absolute HLS programme dates.
  A short decoder guard separates independent muxers. XC response duration
  reflects available media rather than elapsed time across missing intervals.
- Display an unconfirmed recorder state as `unconfirmed` instead of asserting
  a failure without evidence. Genuine error states remain marked as failed.

### Verification and limitations

- Focused synthetic regressions exercise transition timing, exact cleanup,
  audio/video decoding across muxer changes and gaps, and byte-range identity.
- Native Dispatcharr 0.33.0 and package CI gate publication. A previous
  intermittent borrowed-connection rejection was observed, but its
  exact predicate was not retained by older logs; new fixed rejection categories
  support future diagnosis without exposing identifiers or credentials.
- Missing recordings cannot be recovered. Some source changes cannot be
  matched; return to a dedicated source requires exact borrower cleanup first.
  A gapless recording is not guaranteed.

## [0.7.1] - Prerelease

### Fixed

- Keep healthy borrowed connections attached when the native buffer advances
  between Redis reads. Observe the published chunk before its index bound;
  retain all owner, lease, source, client and missing-chunk rejection checks.
  Emit fixed observation rejection categories instead of misreporting every
  failure as an owner/source/profile change.
- Map independent MPEG-TS PES/PCR clocks onto one archive-relative XC timeline.
  Preserve byte offsets and HTTP Range semantics while allowing playable media
  after gaps and source/muxer changes. Missing archive time remains a forward
  clock jump; it is never filled with live or repeated media.
- Keep native catch-up playlists appendable while their bounded programme is
  still recording. Close completed historical windows and exclude later shows.
- Mark fresh recorder muxer attempts as discontinuities even when their archive
  wall-clock intervals are adjacent.
- Retain authentication, lease/session cancellation and raw-mode gap rejection.
  Mixed or unmappable clocks across unsafe boundaries fail closed.

### Verification

- Synthetic audio/video regression checks decoder output, programme duration,
  timestamp wraparound, and byte ranges across independently muxed segments.
- The native 0.32.0/0.33.0 matrix passed for the released source tree; external
  player acceptance is separate from that integration evidence.
- Missing recordings are not reconstructed. The buffer-progress invalidation
  is reproducible with the old source; individual historical failures cannot
  all be uniquely attributed because older logs omit the rejected predicate.

## [0.7.0] - Prerelease candidate

### Fixed

- Export native catch-up with an HLS suffix and optional duration. Resolve known
  unexpanded duration placeholders using guide bounds or a bounded snapshot;
  keep client `lutc` separate from programme end.
- Close historical native playlists at the requested end instead of exposing
  later live media. Explicit `playback=continuous` retains continuous playback.
- Admit local XC media at the requested start even when later archive time is
  missing. Serve only the contiguous prefix, mark partial responses with
  `X-Catchuparr-Archive-Partial: true`, and stop before gaps or discontinuities.
  Numeric XC durations remain minutes; native durations remain seconds.
- Preserve authentication, current channel/network policies, session limits,
  and provider fallback when no local starting media is available.

### Verification

- Focused synthetic regressions cover placeholder handling, historical media
  isolation, finite XC windows, partial archives and missing starts. Native CI
  checks these paths on Dispatcharr 0.32.0 and 0.33.0 before publication.
- HLS recognition depends on client support. Real-player acceptance is not
  implied by synthetic or native integration results. Missing archive material
  is not recovered by this change and partial responses may end early.

## [0.6.10] - Prerelease candidate

### Fixed

- Use the shared channel-access policy introduced in Dispatcharr 0.33.0 for
  local XC playback. Preserve the legacy 0.32.0 helper when the shared module
  is absent. A shared-policy denial or failure never falls back to an older,
  less restrictive visibility check.
- Keep the local XC playlist timestamp parameter as `utc` on newer supported
  cores, instead of selecting `start` for every version except exactly 0.32.0.

### Verification

- Extend authoritative native CI to pinned Dispatcharr 0.32.0 and 0.33.0
  images. Require both executed native steps for trusted release-artifact
  reuse, alongside the successful package job.
- Preserve the 0.32.0 minimum-version policy and API capability checks. Native
  probes use the supported UTC query contract and distinguish the core's
  legacy authentication denials from its newer unauthorized/not-found rules.
- Required native acceptance is pending for this candidate.

## [0.6.9] - Prerelease candidate

### Fixed

- Recover a superseded active borrow episode before admitting another recorder
  opening after restart. Exact current lease and applied authority, an older
  episode fence, absent native projection and confirmed private-client absence
  are required. A permanent native tombstone prevents delayed registration from
  restoring the obsolete episode before SQLite acknowledges its cleanup.
- Preserve ordinary viewers and native source ownership. Missing cleanup proof,
  stale admission, SQL contention or Redis failure keeps new openings blocked;
  existing intent claims are never deleted or reused.

### Verification

- Focused real-SQLite and Redis/Lua regressions cover obsolete active state,
  fresh registration, preserved viewers, lease and authority changes, corrupt
  state, cleanup retries and opening rejection before recovery.
- Requires Dispatcharr 0.32.0 or newer. Authoritative native CI is pending.

## [0.6.8] - Prerelease

### Fixed

- Retain the recorder task, lease and allowed-source position while retrying
  delayed revocation, native stop and HTTP cleanup acknowledgments. A failed
  first source no longer forces reconciliation to restart at that source
  instead of advancing to the next permitted source after confirmed cleanup.
- Continue checking pause, configuration and lease authority during cleanup
  without renewing an intentionally revoked recorder capability. Unconfirmed
  cleanup never authorizes another source.

### Verification

- Synthetic regressions cover delayed native stop and HTTP acknowledgment,
  transient cleanup errors, cancellation and lease loss. The native
  Dispatcharr 0.32.0 scenario withholds real cleanup acknowledgments, checks
  the unchanged lease and absence of replacement connections, then requires
  useful indexed media from the next permitted source.
- Requires Dispatcharr 0.32.0 or newer.

## [0.6.7] - Prerelease candidate

### Fixed

- Restore missing Redis sharing-authority projections during recorder
  reconciliation from exact, committed outbox heads after a Redis/container
  restart. Recovery fails closed on pending transitions, mismatched generations
  or newer conflicting projections, and never replays prior episode snapshots.
- Recover from a due RETURN intent after its exact borrowed episode is closed
  when a different, currently eligible viewer is available. Recovery rechecks
  the current schedule, lease, configuration, control generation, source
  catalog and cleanup proof, then creates a fresh single-use ATTACH intent.
- Preserve the existing live-stability and minimum-switch cooldowns; the old
  RETURN claim is never reused, and an unchanged viewer or unconfirmed cleanup
  does not supersede the pending return.

### Notes

- Requires Dispatcharr 0.32.0 or newer. Required GitHub CI and native
  acceptance remain pending.

## [0.6.6] - Prerelease candidate

### Fixed

- Resume the same admitted ATTACH intent after a transient pre-claim validation
  miss when its durable claim remains unused. The current viewer and recorder
  authority are revalidated, and the SQLite claim remains single-use.

### Notes

- Requires Dispatcharr 0.32.0 or newer. Publication and native acceptance are
  pending.

## [0.6.5] - Prerelease candidate

### Fixed

- Preserve the persisted RETURN admission deadline through first-media
  completion, including the failure-cleanup cooldown bypass. The media
  timestamp remains fixed, and normal returns still observe their admitted
  viewer-return and minimum-switch deadlines.
- Retain the safe exception class and call site when a RETURN completion save
  fails without an exact committed transition.

### Notes

- Requires Dispatcharr 0.32.0 or newer. Publication and native acceptance are
  pending.

## [0.6.4] - Prerelease candidate

### Fixed

- Complete a pending return to an allowed source after its first committed
  archive media, including recovery when the acknowledgement was committed but
  its response was lost. The supervisor completes that acknowledgement before
  observing viewers again, allowing a fresh attach in the same pass.
- Preserve idempotency when a media callback races with supervisor completion;
  retries remain bound to the same recorder attempt, lease and applied source.

### Notes

- Requires Dispatcharr 0.32.0 or newer. Publication and native acceptance are
  pending.

## [0.6.3] - In-place presentation refresh

- Adds read-only Current recordings and Today's recording schedule plugin actions.
- Schedule overview uses the applied schedule and timezone, shows current,
  upcoming and past windows, and marks a global recorder pause.
- Refreshes both action messages in place with compact scheduled-channel rows;
  structured diagnostic and schedule data remain available to callers. This
  presentation update requires no configuration migration or archive change.
- Current-recording rows omit channel numbers and use only the first word of
  the validated M3U profile name.
- Sizes the nonbreaking-space gap between visible rows from static 17px Lato
  measurements calibrated to a 350px row. This is a width estimate, not a
  runtime viewport measurement. Copied text may retain nonbreaking spaces,
  which can be replaced with ordinary spaces in the destination.
- A manually dispatched CI run can explicitly skip native AIO for package/unit
  validation only; pull-request defaults and release evidence requirements are
  unchanged.

## [0.6.2] - Prerelease candidate

### Fixed

- Continue authenticated catch-up playback across programme changes without
  requiring later EPG entries. M3U/XMLTV HLS playlists follow newly indexed
  segments up to a 24-hour session bound; XC streams follow contiguous indexed
  segments within Dispatcharr's duration limit.
- Keep live-edge waiting finite and recorder-aware. XC waits at most 125 seconds
  (the recorder's 120-second media-idle timeout plus five seconds for indexing
  and finalization), stops at a real archive gap, and ends promptly when its
  recorder lease is absent. HLS uses the same edge freshness window.

### Notes

- Requires Dispatcharr 0.32.0; unverified versions are refused. The plugin icon
  remains included. Required GitHub CI and publication are pending.
- Real-player programme-transition acceptance has not been established.

## [0.6.1] - Prerelease candidate

### Changed

- Replace connection-sharing YAML and per-channel overrides with global GUI
  controls for enablement and the three sharing delays. Preserve uniform legacy
  values; require explicit confirmation when legacy channel settings differ.
- Attach a newly initialized recorder immediately to a compatible existing
  viewer connection. Later switches continue to respect configured delays.
- Reuse successful exact-tree CI artifacts for release publication instead of
  repeating full integration acceptance after merge and during release.

### Fixed

- Recover missing Redis sharing authority from validated committed history
  without restoring old viewer grants or recorder leases. Reject malformed
  history and preserve concurrent or newer authority.

### Notes

- Requires Dispatcharr 0.32.0; unverified versions are refused. The plugin icon
  remains included.
- Required GitHub CI and publication are pending for this candidate.

## [0.6.0] - Prerelease


### Added

- Add optional, disabled-by-default sharing of compatible live connections
  already used by ordinary viewers. A dedicated reader consumes the native
  worker's published MPEG-TS buffer without creating another upstream stream
  or provider reservation.
- Add per-channel sharing enablement and live-stability, last-viewer-return
  and minimum-switch cooldowns, persisted with unified configuration Apply.
- Add fenced episode and operation state, signed one-use borrow capabilities,
  exact reader cleanup, retryable recovery and a distinct FFmpeg attempt switch
  signal with segment discontinuities.
- Include the existing Dispatcharr plugin icon in the packaged ZIP as
  `catchuparr/logo.png`.

### Notes

- The full synthetic native acceptance passed on the pinned Dispatcharr 0.32.0
  AIO, and the prerelease was published after required GitHub CI passed.
  See the [0.6.0 guide](docs/candidate-0.6.0.md).

## [0.5.1] - Prerelease candidate, not published

### Added

- Inherit source filters, priority maps and schedules from enabled named
  channel profiles, with direct channel exceptions and explicit day overrides.
- Preserve resolved configuration origins in validation previews and applied
  snapshots.

### Notes

- This candidate is not published. The 453-test suite and full pinned AIO probes
  passed for both supported Dispatcharr versions. Required CI and isolated Dev
  verification remain pending. See the [0.5.1 candidate
  guide](docs/candidate-0.5.1.md).

## [0.5.0] - 2026-10-12

### Added

- Add a disabled-by-default unified-Apply setting to annotate eligible native
  Dispatcharr M3U output with Catchuparr archive catch-up metadata and merge
  covered local programme history into native XMLTV output.
- Add signed channel/profile-scoped capabilities and native archive/segment
  routes that recheck current user access, network scope and session limits.

### Notes

- The 433-test suite and full native AIO probes passed before the final parity
  correction. That correction passed four focused native 0.32.0 cases. User
  acceptance is complete; required release CI remains pending and the version
  is not published.
  See the [0.5.0 candidate guide](docs/candidate-0.5.0.md) for boundaries and
  status.

## [0.4.0] - 2026-10-12

### Added

- Show active Catchuparr archive viewers in native Dispatcharr Timeshift Stats.
- Hide positively identified Catchuparr recorder clients from live Stats
  details, with a separate setting from archive-viewer display.
- Let a native administrator stop a displayed Catchuparr archive viewer. The
  operation revokes that local playback lease.
- Keep stable opaque display IDs for viewers across seeks and session
  replacement; expire inactive Stats rows after 180 seconds without a
  successful playback heartbeat.
- Document all plugin settings, actions, configuration examples, scheduling,
  playback, security and troubleshooting in the README.
- Build and publish a versioned plugin ZIP and SHA-256 checksum through the
  release workflow after all existing CI and native integration jobs pass.

### Notes

- Both new Stats settings default to enabled and use unified configuration
  Apply. The hooks are signature checked against Dispatcharr 0.31.0 and 0.32.0.
- Position, pause state and stream details remain unknown when playback does not
  provide an observed value. Recorder hiding changes the returned Stats copy;
  it does not change provider reservations or live stream state.
- Native XC player acceptance remains a separate validation step.

## [0.3.1] - Development candidate, not published

### Added

- Add `daily`, `weekdays` and `weekend` schedule groups alongside explicit
  weekday entries. More-specific day entries replace the group or daily list.
- Resolve schedule timezone from explicit YAML, a valid container `TZ`, or a
  detectable system timezone, then store the resolved timezone on Apply.
- Add a unified configuration Apply for YAML, schedules, timezone, recording
  enabled, log level, archive path, retention, storage limit, playback user and
  public token-link URL.
- Add immediate Pause and Resume recording actions with stale queued-work
  fencing.
- Add public-base-URL configuration and clearly separated M3U/XMLTV token links.

### Changed

- Reject duplicate or unknown YAML fields, tags, anchors, aliases and merges;
  report field and line information without echoing configuration contents.
- Keep the previously applied configuration active after a validation failure;
  deny recorder admission during incomplete activation recovery.

## [0.3.0] - Development candidate, not published

### Added

- Add weekly schedules globally and per channel rule, with explicit weekday
  windows, overnight intervals, `24:00` end times and a continuous mode.
- Stop scheduled recorders outside their windows and release their provider
  reservation while keeping playback and retention available.
- Add a global recording-enabled control and an immediate Pause/Resume control.
- Add configurable Catchuparr log levels and sanitized recorder-control events.

### Changed

- Apply schedule changes with the channel/source YAML configuration.
- Define schedule windows as local wall-clock time with exclusive ends and
  merging of overlapping or adjacent intervals.

## [0.2.1] - Development candidate, not published

### Added

- Replace the earlier separate channel selection with a versioned YAML
  configuration for channel numbers, names, groups and enabled channel
  profiles.
- Add per-channel-rule M3U source include and exclude filters and source
  priorities.
- Add a Validate preview and an Apply operation for resolved channel and source
  selections.
- Use dedicated recorder workers when an effective source filter or priority
  requires control over the selected source; preserve the allowlist during
  fallback.

### Changed

- Require exact source names already assigned in Dispatcharr; do not
  automatically create or map source assignments.
- Reset obsolete pre-0.2.1 filter selections on first upgrade and require a
  fresh validated Apply. Existing archive data, recordings, general storage
  settings and playback credentials are preserved.

## [0.2.0] - Superseded candidate, not published

- Prototyped separate channel UUID selection and source rules. This interface
  was superseded by the unified YAML configuration in 0.2.1 and is not part of
  the current configuration format.

## Earlier

- The 0.1.4 release introduced the M3U/XMLTV archive playback milestone with
  HLS archive playback. See the
  [0.1.4 release](https://github.com/nilleiz/catchuparr/releases/tag/v0.1.4).
