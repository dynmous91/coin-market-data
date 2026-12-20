# Market Data: Test Scenarios

This is the single list of what is tested and why. Scenarios come from the [requirements](../REQUIREMENTS.md), the [analysis](ANALYSIS.md) and the [design](DESIGN.md). Results are in the [test report](TEST-REPORT.md).

The functional runner reads UT, IT and E2E tables below. It fails if a functional scenario has no test that ran, or if a test has no scenario. Performance experiments use separate opt-in commands and reports. To change a scenario, edit it here and change the test named in the last column.

## Levels

| Level | What runs | Where |
| --- | --- | --- |
| Unit (UT) | One rule at a time, with a controlled clock | `service/src/**`, `web/src/web.test.ts` |
| Integration (IT) | The whole service with simulated exchanges and a real PostgreSQL | `service/tests/` |
| End to end (E2E) | A real browser, the built page, the whole service, PostgreSQL and simulated exchanges | `qa/e2e/` |

Simulated exchanges follow the feed behaviour measured in the analysis and can be made to fail on command.

**Risk** is what a failure would do to the business. High: a customer sees a wrong price as right, or history is lost. Medium: a feature or its explanation fails. Low: an inconvenience.

## Unit scenarios

### Prices, conversion and comparison

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| UT-01 | AC-03, FR-04 | High | BTC at 47,185.94 USDT; only another exchange's rate is known, then its own rate of 18,470 arrives | No value from the other exchange's rate; then exactly Rp871,524,312 | `ac03_converts_exactly_with_the_same_exchange_rate` |
| UT-02 | AC-03, FR-04 | High | Equal prices on two markets, and values ending in half a rupiah | A difference of 0, and exact rounding to whole rupiah | `equal_prices_and_half_rupiah_are_exact` |
| UT-03 | AC-09, FR-05 | High | Binance and Tokocrypto show the same price, without and then with Indodax | Counted once: no comparison alone, then one difference that names both | `ac09_shared_market_counts_once` |
| UT-04 | AC-09, FR-05 | High | Tokocrypto is one trade behind Binance | Never shown as a difference; the newest trade counts | `a_late_copy_of_the_shared_market_is_not_a_difference` |
| UT-05 | FR-05 | Medium | A direct rupiah price ages past 60 s while a converted one is fresh | The comparison uses the direct price first, then the converted one | `prefers_direct_prices_then_falls_back_to_converted` |
| UT-06 | AC-10, FR-06 | High | The last trade is 60 s old, then 61 s | Comparable at 60 s, not at 61 s, and current both times | `ac10_quiet_market_stays_current_but_leaves_the_comparison` |
| UT-07 | AC-11, FR-04 | High | The rate is 300 s old, then 301 s, then interrupted | Usable, too old, interrupted; the original price never changes | `ac11_lost_or_old_rate_leaves_the_original_untouched` |
| UT-08 | AC-09 | Medium | The same trade ID arrives from both shared exchanges, with equal and different prices | Match and mismatch are told apart | `compares_the_same_trade_across_exchanges` |

### Status, ordering and disruptions

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| UT-09 | AC-04, AC-06, FR-06 | High | A feed is confirmed, lost, still lost after 29 s and 30 s, then confirmed | Current, stale, stale, unavailable, current | `follows_the_status_rules` |
| UT-10 | AC-10, FR-06 | High | Ten minutes without a trade while the feed answers | Stays current | `a_quiet_market_stays_current_while_the_feed_answers` |
| UT-11 | AC-04, FR-06 | High | An adapter hangs and confirms nothing for 8 s | Turns stale anyway | `silence_is_noticed_even_if_the_adapter_hangs` |
| UT-12 | FR-08 | High | The same trade or an older one arrives again | The newer price stays | `never_replaces_a_trade_with_an_older_one` |
| UT-13 | FR-08 | High | Trades with IDs, sequence numbers or only a time | ID or sequence decides before time | `orders_by_id_or_sequence_before_time` |
| UT-14 | FR-08 | Medium | A stream trade and a REST trade in the same second | The stream wins | `stream_wins_ties_against_rest` |
| UT-15 | AC-08, FR-09 | Medium | Two pairs of an exchange fail and recover at different times | One disruption naming both, ended by the last recovery | `one_disruption_covers_every_pair_until_all_recover` |

### Exchange messages

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| UT-16 | FR-01 | High | A recorded Binance trade message | Exact price, quantity, ID and time | `decodes_a_recorded_trade` |
| UT-17 | FR-08 | Medium | Subscription replies, one of them for another request | Only its own reply counts | `acknowledges_only_its_own_subscription` |
| UT-18 | FR-08 | Medium | Shutdown notice, refusal and damaged messages | Each is recognised | `recognises_shutdown_refusal_and_malformed_messages` |
| UT-19 | AC-05, FR-08 | High | Three Indodax trades under one offset | No false gap | `several_trades_under_one_offset_are_not_a_gap` |
| UT-20 | AC-05, FR-08 | High | An Indodax offset is skipped, another repeated | A gap, and a message ignored | `a_skipped_offset_is_a_gap_and_a_repeated_one_is_ignored` |
| UT-21 | FR-01 | High | Indodax sends prices as JSON numbers with decimals | Read without rounding | `reads_fractional_json_numbers_exactly` |
| UT-22 | AC-05, FR-08 | High | Indodax replays messages with and without `recovered` | Complete only when the exchange says so | `replay_counts_as_recovered_only_when_the_exchange_says_so` |

### Recording and repair

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| UT-23 | FR-10 | High | Several trades in one second | Highest and lowest are kept; the record closes 2 s later | `keeps_every_extreme_and_closes_two_seconds_later` |
| UT-24 | FR-10 | Medium | A trade arrives late for its second | Its record is corrected | `a_late_trade_corrects_its_record` |
| UT-25 | AC-14, FR-10 | High | The connection goes quiet, then returns | Progress stops and a gap follows | `progress_stops_when_the_connection_goes_quiet_and_a_gap_follows` |
| UT-26 | AC-14, FR-10 | Medium | A trade arrives too late to correct its record | A gap is opened | `a_trade_too_old_to_correct_opens_a_gap` |
| UT-27 | AC-15, FR-10 | High | The disk queue fills up and works again later | The lost time becomes a gap | `a_full_queue_becomes_a_gap_once_it_works_again` |
| UT-28 | FR-10 | High | A standby copy takes over recording | Its waiting time is not hidden | `taking_over_never_hides_the_time_spent_standing_by` |
| UT-29 | AC-15, FR-10 | High | Records are read from the queue, and some are confirmed | Order is kept; only confirmed records are deleted | `keeps_order_and_deletes_only_after_confirmation` |
| UT-30 | AC-15, FR-10 | High | A restart after a crash in the middle of writing a line | Complete records survive | `survives_a_restart_and_a_torn_last_line` |
| UT-31 | FR-10 | Medium | The queue reaches its limit | It refuses more | `refuses_to_grow_past_its_limit` |
| UT-32 | AC-14, FR-10 | High | Recent trades cover more than the gap | Only seconds inside the gap are rebuilt | `rebuilds_seconds_inside_the_gap_only` |
| UT-33 | AC-14, FR-10 | Medium | Some minutes in an exchange's history are missing | Missing minutes are found and joined | `finds_and_joins_unrecorded_minutes` |

### Service limits and configuration

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| UT-34 | AC-07 | Medium | Viewers reach the total and the per-address limit, then one leaves | Refused with the right reason, then admitted | `limits_streams_and_releases_them` |
| UT-35 | AC-07 | Medium | A client uses up its requests, then waits | Refused, then allowed; others are unaffected | `refills_request_allowance_over_time` |
| UT-36 | FR-01 | Medium | The default configuration | Nine quotations | `default_configuration_lists_nine_quotations` |
| UT-37 | FR-10 | High | A reused quotation ID, or an unknown setting | Refused at startup | `rejects_reused_quotation_ids_and_unknown_settings` |
| UT-38 | FR-10 | High | The recorder or the writer crashes | The service notices and stops, so it can be restarted | `a_crashed_recorder_or_writer_is_noticed` |
| UT-52 | FR-09 | Medium | The same problem occurs 500 times in half a second | Logged once, then with how many were left out | `a_repeated_event_is_logged_once_per_period_and_counted` |
| UT-53 | FR-09 | Low | `LOG_FORMAT` has an unknown value | Refused at startup | `an_unknown_log_format_is_refused` |

### Page logic

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| UT-39 | FR-02 | High | Prices with more digits than a computer number can hold | Every digit is shown | `keeps every digit of a price` |
| UT-40 | FR-02 | Medium | Very small values, short values and an unknown exchange | Shown correctly | `handles small, short and unknown values` |
| UT-41 | FR-02 | Medium | Times today and on another day | Jakarta time, with the date when it is not today | `shows Jakarta time, with the date when it is not today` |
| UT-42 | FR-06 | Medium | Ages from under a second to hours | Plain words | `describes ages in words` |
| UT-43 | AC-14, FR-11 | High | A chart with a gap between prices | The last price is carried forward, but not across the gap | `carries the last price forward but never across a gap` |
| UT-44 | AC-14, FR-11 | High | Gaps that touch a price, and missing conversions | The line breaks | `breaks at a gap that ends where the next price starts, and at missing conversions` |
| UT-45 | FR-11 | Low | No prices, and a repaired gap | Nothing drawn, and no break | `draws nothing without prices and ignores repaired gaps` |
| UT-46 | FR-11 | Low | Price ranges for the axis | Round steps | `chooses round axis steps` |
| UT-47 | FR-11 | Low | Periods of a day, a month and a year | Minutes, hours and days | `chooses detail by period length` |
| UT-48 | AC-12 | High | The stream falls silent | Not live within 10 s, then reconnects | `says prices are not live within 10 s of silence and then reconnects (AC-12)` |
| UT-49 | AC-12, FR-06 | High | Messages arrive more than 8 s late on a slow connection | Not called live, even if the clocks differ | `does not call prices live when messages arrive far behind, whatever the clocks say` |
| UT-50 | AC-12 | Low | Reconnecting fails repeatedly | Waits grow to 10 s at most; stopping stops | `waits longer after repeated failures and stops when asked` |

| UT-51 | FR-06, FR-11 | High | Server clock is synchronized with a device two hours slow; device wall clock then jumps four hours | History and ages continue to use elapsed server time | `keeps history and market ages on server time despite device clock changes` |
| UT-54 | FR-11 | High | A long history arrives in ten parts | Every part is read | `reads every part of a long period` |
| UT-55 | AC-14, FR-11 | Medium | A gap is cut between two parts | Shown and counted as one gap | `counts a gap that is cut between two parts once` |
| UT-56 | FR-11 | Low | The service answers with a next part that does not advance | Stops with an error instead of asking forever | `stops when the history does not continue` |

## Integration scenarios

### Live prices

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| IT-01 | AC-01, FR-01, FR-02 | High | Three working exchanges | Nine quotations in the snapshot and the stream | `ac01_snapshot_and_stream_show_all_quotations` |
| IT-02 | AC-02, AC-07, FR-03 | High | 20 viewers and 30 price changes | 95% delivered within 1 s | `ac02_ac07_price_changes_reach_every_viewer_within_a_second` |
| IT-03 | AC-04, AC-06, AC-08, FR-07, FR-09 | High | Binance stops answering but keeps its connection open, then returns | Stale within 10 s, unavailable after 30 s, others unaffected, current within 30 s, one disruption logged | `ac04_ac06_ac08_silent_exchange_is_isolated_and_recovers` |
| IT-04 | AC-05, FR-08 | High | One pair silently stops arriving | Only that pair turns stale within 10 s, and it is repaired | `ac05_dropped_subscription_is_noticed_and_repaired` |
| IT-05 | AC-05, FR-08 | Medium | An exchange closes the connection | Visible within 1 s, then recovered | `closed_connection_is_visible_at_once` |
| IT-06 | FR-08 | High | A price jumps by more than 10%: once real, once faulty | Shown only after the exchange confirms it | `implausible_price_is_shown_only_after_confirmation` |
| IT-07 | AC-15, FR-07 | Medium | The service runs without a history database | Live prices work; history explains itself | `live_prices_work_without_history_and_bad_requests_are_explained` |
| IT-08 | AC-07 | High | A viewer stops reading for 8 s | It gets a fresh snapshot, not a backlog of old prices | `slow_viewer_gets_a_fresh_snapshot_instead_of_a_long_backlog` |
| IT-09 | AC-04, FR-07 | High | An exchange is unreachable from the start | The others work, and the service reports ready | `unreachable_exchange_does_not_hold_back_the_others` |
| IT-10 | FR-08 | High | The planned replacement of a Binance connection, before its 24-hour limit | Every trade shown, never stale, no disruption | `planned_reconnection_is_invisible_to_customers` |
| IT-37 | AC-04, AC-06, FR-06 | High | Every feed pauses just long enough for the market's clock to mark prices stale, while the connections survive | Current again without reconnecting; before, such prices stayed unavailable until the next disconnection | `a_pause_that_the_connection_survives_does_not_leave_prices_stale` |

### Public interface

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| IT-11 | FR-11 | Medium | Unknown exchange or pair, invalid time, future time, empty period, unknown interval | A clear 404 or 400 | `bad_history_requests_get_a_clear_error` |
| IT-12 | FR-11, AC-07 | Medium | One client sends 40 history requests at once | 429 with a time to retry; live prices unaffected | `history_requests_are_limited_without_affecting_live_prices` |
| IT-13 | AC-07 | Medium | More viewers than the service allows, then one leaves | 503 or 429, then admitted | `full_service_refuses_viewers_politely_and_frees_places` |
| IT-14 | FR-09 | High | Operator addresses and the API reference are requested on the public port | Not found; security headers are present | `operator_endpoints_are_not_public_and_responses_are_hardened` |
| IT-15 | FR-03 | Medium | Five price changes, then a new viewer | Numbers without holes, only what changed, and the same state for the new viewer | `updates_are_numbered_and_carry_only_what_changed` |
| IT-31 | FR-02, FR-06, FR-09, FR-11 | High | Every endpoint is asked for every answer the API contract lists, including refusals and stream events | Status, headers and every field are as described, nothing is undescribed, and no listed answer is missing | `every_documented_answer_is_real_and_matches_the_contract` |
| IT-32 | FR-11 | Low | The examples in the API contract | Each has the described form | `documented_examples_have_the_documented_form` |
| IT-33 | FR-11 | Medium | The service's answers are changed without updating `docs/openapi.json` | The test fails, so the change is seen in review | `the_published_contract_is_up_to_date` |

### History

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| IT-16 | AC-13, FR-11 | High | Lookups before, on, between and after trades | The exact price and time, or an honest "uncertain" | `ac13_past_prices_are_exact_before_on_and_between_trades` |
| IT-17 | FR-10 | High | The same records are written twice, then a less complete one | One record per second; the most complete stays | `records_are_idempotent_and_never_replaced_by_less_complete_ones` |
| IT-18 | AC-13, AC-14, FR-11 | High | Lookups and conversions around a gap and an old rate | Uncertain answers say so; no value from an unusable rate | `gaps_make_answers_uncertain_and_cut_conversion` |
| IT-19 | FR-11 | Medium | 1,500 seconds across a month boundary | Every second once, in pages of at most 1,000 | `long_periods_continue_where_they_stopped_across_months` |
| IT-20 | FR-11 | Medium | Trades on hour and day boundaries | Summaries match their seconds; the end is excluded | `hour_and_day_summaries_match_their_seconds` |
| IT-21 | FR-10 | High | The recording and reading accounts try to delete | Refused by the database | `accounts_have_only_the_permissions_they_need` |
| IT-22 | AC-14, FR-10 | High | Trades continue while the service is stopped | Every trade is in the history exactly once | `ac14_everything_missed_while_stopped_is_repaired` |
| IT-23 | AC-14, FR-10 | High | An Indodax gap longer than its recent trades | Repaired by the minute, and labelled so | `ac14_long_indodax_gap_is_labelled_with_minute_detail` |
| IT-24 | AC-05, FR-10 | Medium | Indodax replays a short interruption | No gap | `indodax_replay_leaves_no_gap` |
| IT-25 | AC-05, FR-08, FR-10 | High | Single messages are lost on healthy connections | Noticed on each exchange and refilled | `ac05_skipped_messages_are_noticed_and_refilled` |
| IT-26 | AC-15, FR-10 | High | The database fails for a while, and the service restarts meanwhile | Live prices continue; nothing lost or duplicated | `ac15_database_outage_loses_and_duplicates_nothing` |
| IT-27 | FR-10 | High | A new copy of the service replaces the old one | No gap | `overlapping_copies_hand_over_recording_without_a_gap` |
| IT-28 | FR-10 | High | The recording copy stops while another stands by | The other takes over and repairs the interruption | `standby_copy_takes_over_and_repairs_the_interruption` |
| IT-29 | FR-10 | High | The database connection holding the recording lock breaks | Recording continues without loss | `recording_survives_a_broken_lock_connection` |
| IT-30 | FR-10 | High | An exchange dates a trade 1970 | It is rejected, and recording continues | `a_trade_with_an_absurd_date_does_not_block_recording` |
| IT-34 | AC-14, FR-11 | Medium | Recording is interrupted, and a period ends or starts in the future | Missing time ends now; the future is empty, not a gap | `a_future_period_is_empty_and_never_a_gap` |
| IT-38 | AC-11, FR-04, FR-11 | High | The price is recorded, but recording of its USDT/IDR rate is interrupted | The converted period has no value there and says why, like a single lookup | `an_interrupted_rate_is_not_used_in_a_converted_period` |
| IT-39 | AC-14, FR-11 | High | A period with 1,200 gaps | No gap is left out; the last ones are joined | `more_gaps_than_fit_in_an_answer_are_joined_not_dropped` |

### Finding causes

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| IT-35 | FR-09 | Medium | Five history requests at once while the database is unreachable | Each answer's own `X-Request-Id` finds its cause in the log; failures are counted; every metric is explained; no password or client-chosen number is logged | `a_request_number_leads_to_the_cause_of_a_failure` |
| IT-36 | AC-08, AC-14, FR-09, FR-10 | Medium | An exchange disconnects while prices are recorded | The log shows the lost and the new connection, how long it lasted, and each gap from opening to repair under one number | `an_interruption_can_be_followed_until_its_repair` |

## End-to-end scenarios

### Watching the market

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| E2E-01 | AC-01, FR-01, FR-02 | High | A customer opens the page | Nine quotations with exchange, pair, price, rupiah value, status and age | a customer sees all nine quotations |
| E2E-02 | AC-02, FR-03 | High | 40 price changes while the page is open and other prices keep changing | 95% visible in the browser within 1 s | a price change is shown within one second |
| E2E-03 | AC-02, FR-05 | High | The business scenario in section 3 of the requirements: prices move within seconds | The lowest moves from the shared market to Indodax, with the right difference | the cheapest market changes while the customer watches |
| E2E-04 | AC-03, FR-04 | High | BTC in USDT on exchanges with different rates; one rate changes | Each is converted with its own rate, and shows the original, the rate and its time | a converted price shows its original and its rate |
| E2E-05 | AC-03, FR-04 | High | Indodax has no USDT/IDR price yet | The original stays, the page explains why, and no zero prices appear | without a rate the original price stays and is not compared |
| E2E-06 | AC-09, FR-05 | High | Binance is ahead of Tokocrypto and Indodax has no BTC price | No difference between the two; the shared market is explained | a late copy of the shared market is never a price difference |
| E2E-07 | AC-10, FR-06 | High | Indodax BTC last traded 10 minutes ago, with a healthy feed | Connected, "10 minutes ago", not compared | a quiet market stays connected but is not compared |
| E2E-08 | AC-11, FR-04 | High | Binance's rate is 6 minutes old | Converted value marked unusable; the original is untouched | an old conversion rate makes only the converted value unusable |
| E2E-09 | AC-07 | Medium | Six customers during a burst of 30 changes | All see the same last price and comparison | several customers see the same final prices |

### When something breaks

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| E2E-10 | AC-04, AC-06, AC-08, FR-07, FR-09 | High | Binance goes silent, then returns with a new price | Stale within 10 s, unavailable later, others live, recovered within 30 s; the operator sees cause, start and end | a silent exchange is isolated, explained and recovers |
| E2E-11 | AC-05, FR-08 | High | One Tokocrypto pair silently stops | The missed price is recovered; the operator sees the pair and the cause | one silent pair is marked without blaming the exchange |
| E2E-12 | AC-11, FR-04 | High | Indodax's rate is interrupted | Converted value marked; the original stays; no comparison | an interrupted rate marks the conversion, not the price |
| E2E-13 | AC-04, AC-06, FR-07 | High | All three exchanges go silent | No price is called current and there is no comparison; all recover | every exchange failing at once leaves no price called current |
| E2E-14 | AC-12 | High | The customer's network freezes without closing | A banner within 10 s, prices not live, then recovery | a frozen customer connection is admitted |
| E2E-15 | AC-12 | High | The customer's network is cut | The same | a cut customer connection is admitted |
| E2E-16 | AC-12, FR-08 | Medium | The service is restarted during a visit | A banner, then live prices without reloading | the page survives a restart of the service |

### Looking back

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| E2E-17 | AC-13, FR-11 | High | A customer in New York asks for moments before, on, between and after trades, in WIB | The last trade at or before each moment | the price at a past moment is the last trade before it |
| E2E-18 | AC-13, FR-04, FR-11 | High | A past USDT price with a fresh rate, then with an old one | Converted with the rate of that time; otherwise explained | a past USDT price is converted with the rate of that time |
| E2E-19 | AC-13, FR-11 | Medium | A moment before recording began, and one in the future | Each is explained | impossible moments are explained |
| E2E-20 | AC-14, FR-11 | High | A period that could not be recorded | Listed, the line breaks, and answers inside it are uncertain | a recording gap is visible and makes answers uncertain |
| E2E-21 | AC-14, FR-10 | High | A trade happens while the service is stopped | It can be looked up afterwards | trades missed while stopped are found in the history |
| E2E-22 | AC-15, FR-10 | High | The database is cut off, then returns | Live prices continue, history explains itself, and the missed price is stored | live prices continue without the history database |
| E2E-23 | FR-11 | Medium | Changing period and currency, and opening the table | Each shows the right prices | history offers periods, currencies and a table |
| E2E-24 | FR-06, FR-11 | High | The customer's clock is two hours slow; an earlier price and a different price two minutes ago are recorded; then the device clock jumps forward while the page is open | Correct age and past lookup; chart shows the latest recorded price | a wrong device clock changes neither ages nor history |

### Access and safety

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| E2E-25 | WCAG 2.2 AA | Medium | Normal, disrupted, history and offline views, in light mode | No violations that can be detected automatically | no WCAG AA violations in light mode |
| E2E-26 | WCAG 2.2 AA | Medium | The same in dark mode | The same | no WCAG AA violations in dark mode |
| E2E-27 | WCAG 2.2 AA | Medium | History is opened, read and closed using only the keyboard | Everything works, and focus returns | history works with the keyboard alone |
| E2E-28 | FR-02 | Medium | A phone 320 pixels wide | Nothing is cut off sideways | the page fits a small phone |
| E2E-29 | FR-02 | Medium | Normal use with the production security policy | No errors, and no requests to other sites | the page runs under its security policy without errors |


## Performance scenarios (separate opt-in suites)

| ID | Covers | Risk | Given / when | Expected | Test |
| --- | --- | --- | --- | --- | --- |
| PT-01 | AC-02, AC-07, FR-03, FR-10 | High | 1,000 simulated SSE clients including 50 slow clients, 30 minutes at ≥5× observed peak trade load, isolated PostgreSQL | Healthy viewers p95 ≤1 s; zero incorrect or missed serial updates without resync, zero history discrepancies/gaps; proposed service RSS ≤256 MB and mean CPU ≤50% of one core | `load` |
| PT-02 | AC-02, AC-07, FR-03 | High | Local simulated feeds, no history DB, 1,000 active streams ramp to configured 1,200, then 20 waves of 300 additional requests (maximum 64 outstanding per wave) | All 6,000 excess attempts return 503 with Retry-After; admitted streams stay connected; canary SSE p95 ≤1 s over 20 price changes; release 200 slots and refill them within 30 s (proposed recovery gate) | `spike_above_production_stream_limit_preserves_live_service_and_recovers` |

### Outstanding quality experiments (not automated or run by this review)

| ID | Requirement | Workload and measurement | Acceptance / status |
| --- | --- | --- | --- |
| PLAN-01 | AC-07, AC-15 | 1,000 SSE viewers plus concurrent history queries, 30-minute isolated DB outage then recovery; compare generated trades with stored bars; capture history p50/p95/p99, DB pool saturation, queue bytes/age and drain time | Live p95 ≤1 s; zero missing/duplicate bars after recovery; history p95 ≤500 ms proposed; recovery drain target TBD |
| PLAN-02 | AC-14, FR-10 | Stop recording for 10 min and 2 h with replayable and non-replayable fixtures | Exact repair or explicit gap and detail level |
| PLAN-03 | AC-16 | Restore an isolated backup to a fresh database; compare row counts, per-pair hashes, gap records and daily closes | RPO ≤5 min, RTO ≤4 h (proposed); blocked pending backup implementation |
| PLAN-04 | FR-03, FR-06, FR-08 | 72 h observational soak at normal real exchange traffic, no extra exchange load; capture RSS/CPU trend, reconnects, freshness and availability | No unbounded growth or unexplained gaps; 99.5% service availability monthly is proposed, not proven by 72 h |
| PLAN-05 | FR-11 | 5-year representative history data in isolated disposable DB; mix point lookup, range and paginated queries | History p95 ≤500 ms proposed, no lost/duplicated points, report p99 and disk/index sizes |
| PLAN-06 | FR-09 | Trigger simulated exchange and history failures with deployed observability stack | Operator identifies exact issue and receives alert; blocked until monitoring/alerts exist |
| PLAN-07 | FR-02, FR-11 | Firefox, Safari, physical mobile and screen reader acceptance | Verified accessibility and accurate, usable display; automated axe checks alone are insufficient |
