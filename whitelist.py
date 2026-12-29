# Vulture whitelist: confirmed false positives only.
# One entry per identifier; vulture matches whitelist names across all of src/.
# Class fields on contract models are read as dict keys/JSON, not attributes.
ACTIVE_SEED_PATH  # public registry seed path attribute rebound via bind_source_registry_paths
DAYFORCE_PAGE_SIZE  # documents Dayforce's fixed 50/page contract (API has no page-size param)
FetchContext  # public jobs contract dataclass kept by 2026-12-29 decision
FetchResult  # public jobs contract dataclass kept by 2026-12-29 decision
GREENHOUSE_JOBS_URL_TEMPLATE  # re-exported through jobs_fetcher lazy compatibility table
KNOWN_TWIN_URLS_DEFAULT_RELATIVE_PATH  # consumed by repo_health registry URL guardrail outside vulture's src scan
LimitFlags  # ctypes Win32 job-object field set for native API layout
LocalDataBackupPayloadSchema  # LocalDataBackup contract schema kept by 2026-12-29 decision
ManifestSchema  # consumed by scripts/orchestrator.py, outside vulture's src scan
OPS_HISTORY_PATH  # legacy history path root binding re-rooted by entrypoint seam and tests
PENDING_SEED_PATH  # public registry seed path attribute rebound via bind_source_registry_paths
SYNC_CONFIG_PATH  # legacy sync-config path root binding re-rooted by entrypoint seam and tests
SYNC_RUNTIME_PATH  # legacy sync-runtime path root binding re-rooted by entrypoint seam and tests
__dir__  # PEP 562 dynamic module export/compat hook
__getattr__  # PEP 562 dynamic module export/compat hook
_candidate_packaged_sync_config_paths  # consumed by scripts/build_ship_bundle.py, outside src scan
_fetch_json_feed_payload  # direct JSON-feed pagination tests, outside src scan
_parse_remote_ok_payload_compat  # accessed via sys.modules dynamic compat reference
_parse_remotive_payload_compat  # accessed via sys.modules dynamic compat reference
_send_bytes  # private Handler response alias kept for compatibility with test/caller surface
_write_fetch_report_history_backup  # consumed by tests/test_fetch_report_history_backup.py
activityLog  # contract/model field read as dict key or JSON; not an attribute read
adapterCounts  # contract/model field read as dict key or JSON; not an attribute read
adapterHttpConcurrency  # contract/model field read as dict key or JSON; not an attribute read
adapterTimings  # contract/model field read as dict key or JSON; not an attribute read
allowedSamePrimaryUrlCount  # contract/model field read as dict key or JSON; not an attribute read
alreadyCompleted  # contract/model field read as dict key or JSON; not an attribute read
alreadyRunning  # contract/model field read as dict key or JSON; not an attribute read
applicationStatus  # contract/model field read as dict key or JSON; not an attribute read
apply_source_bundle_reconciliation  # consumed by tools/source_bundle_reconcile.py and tests
attachmentsCount  # contract/model field read as dict key or JSON; not an attribute read
availabilityAttention  # contract/model field read as dict key or JSON; not an attribute read
availabilityCheckedAt  # contract/model field read as dict key or JSON; not an attribute read
availabilityEvidence  # contract/model field read as dict key or JSON; not an attribute read
availabilityStatus  # contract/model field read as dict key or JSON; not an attribute read
availabilityUnavailableAt  # contract/model field read as dict key or JSON; not an attribute read
availabilityVerifiedAt  # contract/model field read as dict key or JSON; not an attribute read
backfill_source_records  # one-time history backfill driven by tests; not on live path
blobDataUrl  # contract/model field read as dict key or JSON; not an attribute read
blockedByDifferentPrimaryUrlCount  # contract/model field read as dict key or JSON; not an attribute read
blockedMergeReason  # contract/model field read as dict key or JSON; not an attribute read
blockerDetails  # contract/model field read as dict key or JSON; not an attribute read
blockingReviewQueueCount  # contract/model field read as dict key or JSON; not an attribute read
blocksLifecycle  # contract/model field read as dict key or JSON; not an attribute read
browserFallbackCooldownMinutes  # contract/model field read as dict key or JSON; not an attribute read
browserFallbackMaxWorkers  # contract/model field read as dict key or JSON; not an attribute read
build_checkpoint_tag_plan  # consumed by scripts/publish_source_sync_checkpoint_tags.py and tests
build_fetch_live_task_payload  # direct tests outside vulture's src scan
build_unknown_country_bucket_manifest  # consumed by scripts/location_unknown_country_manifest.py and tests
bulk_execute  # test-facing storage helper outside vulture's src scan
bundleEvidenceOrigin  # contract/model field read as dict key or JSON; not an attribute read
cadenceMinutes  # contract/model field read as dict key or JSON; not an attribute read
carriedBlockingReviewQueueCauseCounts  # contract/model field read as dict key or JSON; not an attribute read
carriedBlockingReviewQueueCount  # contract/model field read as dict key or JSON; not an attribute read
carriedBundleExamples  # contract/model field read as dict key or JSON; not an attribute read
carriedBundleReconciliationRecommendation  # contract/model field read as dict key or JSON; not an attribute read
carriedCollisionLikelyHistoricalCount  # contract/model field read as dict key or JSON; not an attribute read
carriedHighRiskReviewQueueCount  # contract/model field read as dict key or JSON; not an attribute read
carriedHistoricalRoleBucketCount  # contract/model field read as dict key or JSON; not an attribute read
carriedLocationPollutionAudit  # contract/model field read as dict key or JSON; not an attribute read
carriedLocationPollutionEvidence  # contract/model field read as dict key or JSON; not an attribute read
carriedMonitorReviewQueueCauseCounts  # contract/model field read as dict key or JSON; not an attribute read
carriedMonitorReviewQueueCount  # contract/model field read as dict key or JSON; not an attribute read
carriedSourceBundleCollisionCount  # contract/model field read as dict key or JSON; not an attribute read
carriedSourceBundleProvenanceMismatchAmbiguousCount  # contract/model field read as dict key or JSON; not an attribute read
carriedSourceBundleProvenanceMismatchCount  # contract/model field read as dict key or JSON; not an attribute read
carriedSourceBundleProvenanceMismatchExamples  # contract/model field read as dict key or JSON; not an attribute read
carriedSourceBundleProvenanceMismatchMovableCount  # contract/model field read as dict key or JSON; not an attribute read
causeEvidence  # contract/model field read as dict key or JSON; not an attribute read
cb  # ctypes Win32 struct field set for native API layout
check_manifest_against_rows  # consumed by scripts/location_unknown_country_manifest.py and tests
circuitBreakerCooldownMinutes  # contract/model field read as dict key or JSON; not an attribute read
circuitBreakerFailures  # contract/model field read as dict key or JSON; not an attribute read
classificationCounts  # contract/model field read as dict key or JSON; not an attribute read
clear_counters  # test-facing timing counter reset outside vulture's src scan
clear_fetch_output_count_cache  # cache reset driven by tools/pipeline audits and tests
clear_source_registry_write_refusal  # test-facing clear after refused startup
close_connection  # HTTP server framework connection attribute
coldSourceCadenceMinutes  # contract/model field read as dict key or JSON; not an attribute read
collisionReviewHint  # contract/model field read as dict key or JSON; not an attribute read
companyType  # contract/model field read as dict key or JSON; not an attribute read
compare_failure_class_counts  # consumed by tools/fetch_failure_delta.py and tests
concreteSharedIdentifierTokens  # contract/model field read as dict key or JSON; not an attribute read
contactedAt  # contract/model field read as dict key or JSON; not an attribute read
contentUpdatedAt  # contract/model field read as dict key or JSON; not an attribute read
contractType  # contract/model field read as dict key or JSON; not an attribute read
countsUpdatedAt  # contract/model field read as dict key or JSON; not an attribute read
coverageScope  # contract/model field read as dict key or JSON; not an attribute read
createdAt  # contract/model field read as dict key or JSON; not an attribute read
currentRunBlockingMergeExamplesByReason  # contract/model field read as dict key or JSON; not an attribute read
currentRunBlockingNonPrimaryMergeReasonCounts  # contract/model field read as dict key or JSON; not an attribute read
currentRunBlockingReviewQueueCauseCounts  # contract/model field read as dict key or JSON; not an attribute read
currentRunBlockingReviewQueueCount  # contract/model field read as dict key or JSON; not an attribute read
currentRunHighRiskReviewQueueCount  # contract/model field read as dict key or JSON; not an attribute read
currentRunMergeExamples  # contract/model field read as dict key or JSON; not an attribute read
currentRunMergeExamplesByReason  # contract/model field read as dict key or JSON; not an attribute read
currentRunMergeGateTierCounts  # contract/model field read as dict key or JSON; not an attribute read
currentRunMergedCount  # contract/model field read as dict key or JSON; not an attribute read
currentRunMonitorNonPrimaryMergeReasonCounts  # contract/model field read as dict key or JSON; not an attribute read
currentRunMonitorReviewQueueCauseCounts  # contract/model field read as dict key or JSON; not an attribute read
currentRunMonitorReviewQueueCount  # contract/model field read as dict key or JSON; not an attribute read
currentRunNonPrimaryMergeCounts  # contract/model field read as dict key or JSON; not an attribute read
currentRunNonPrimaryMergeReasonCounts  # contract/model field read as dict key or JSON; not an attribute read
currentRunRoleBucketCount  # contract/model field read as dict key or JSON; not an attribute read
currentRunSourceBundleCollisionCount  # contract/model field read as dict key or JSON; not an attribute read
customJobs  # contract/model field read as dict key or JSON; not an attribute read
customSourceLabel  # contract/model field read as dict key or JSON; not an attribute read
daemon_threads  # HTTP server daemon-thread configuration attribute
dedupAuditGate  # contract/model field read as dict key or JSON; not an attribute read
dedupReviewAction  # contract/model field read as dict key or JSON; not an attribute read
dedupReviewStatus  # contract/model field read as dict key or JSON; not an attribute read
dedupReviewUpdatedAt  # contract/model field read as dict key or JSON; not an attribute read
dedupReviewUpdatedBy  # contract/model field read as dict key or JSON; not an attribute read
dedupSkipped  # contract/model field read as dict key or JSON; not an attribute read
dedupSkippedReasons  # contract/model field read as dict key or JSON; not an attribute read
deferredByAdapter  # contract/model field read as dict key or JSON; not an attribute read
deferredByCap  # contract/model field read as dict key or JSON; not an attribute read
deferredReasons  # contract/model field read as dict key or JSON; not an attribute read
disagreementClassification  # contract/model field read as dict key or JSON; not an attribute read
disagreementClassificationEvidence  # contract/model field read as dict key or JSON; not an attribute read
disagreementEvidence  # contract/model field read as dict key or JSON; not an attribute read
disagreementGateDisposition  # contract/model field read as dict key or JSON; not an attribute read
disagreementGateEvidence  # contract/model field read as dict key or JSON; not an attribute read
discoverableButDeferredCount  # contract/model field read as dict key or JSON; not an attribute read
distinctLocationCount  # contract/model field read as dict key or JSON; not an attribute read
do_DELETE  # BaseHTTPRequestHandler method dispatch
do_OPTIONS  # BaseHTTPRequestHandler method dispatch
do_PATCH  # BaseHTTPRequestHandler method dispatch
do_POST  # BaseHTTPRequestHandler method dispatch
do_PUT  # BaseHTTPRequestHandler method dispatch
duplicateCount  # contract/model field read as dict key or JSON; not an attribute read
duplicateRate  # contract/model field read as dict key or JSON; not an attribute read
duplicateReasons  # contract/model field read as dict key or JSON; not an attribute read
durationMs  # contract/model field read as dict key or JSON; not an attribute read
dwSize  # ctypes Win32 struct field set for native API layout
email  # contract/model field read as dict key or JSON; not an attribute read
enabledByDefault  # contract/model field read as dict key or JSON; not an attribute read
encrypt_private_key_pem_for_embedded  # consumed by sync-config scripts and tests outside src scan
encrypt_private_key_pem_with_passphrase  # consumed by sync-config scripts and tests outside src scan
entry_type  # protocol/callback parameter required by shared signature
exc_type  # context-manager __exit__ protocol parameter required by signature
existingDedupKey  # contract/model field read as dict key or JSON; not an attribute read
exit_snapshot  # consumed by tests/test_shared_http_batch_lifecycle.py
exportedAt  # contract/model field read as dict key or JSON; not an attribute read
extract_redirect_failures  # consumed by discovery tests and archive script
failedProbeCount  # contract/model field read as dict key or JSON; not an attribute read
failureCount  # contract/model field read as dict key or JSON; not an attribute read
failure_class_counts  # consumed by tools/fetch_failure_delta.py and tests
failuresResolvedByBrowser  # contract/model field read as dict key or JSON; not an attribute read
fetchStrategy  # contract/model field read as dict key or JSON; not an attribute read
fetchedAt  # contract/model field read as dict key or JSON; not an attribute read
finishedAt  # contract/model field read as dict key or JSON; not an attribute read
firstSeenAt  # contract/model field read as dict key or JSON; not an attribute read
fixedByGenericRoleGuardCount  # contract/model field read as dict key or JSON; not an attribute read
forceBootstrap  # contract/model field read as dict key or JSON; not an attribute read
foundEndpointCount  # contract/model field read as dict key or JSON; not an attribute read
generatedCount  # contract/model field read as dict key or JSON; not an attribute read
generatedCountByStage  # contract/model field read as dict key or JSON; not an attribute read
get_full_url  # http.cookiejar protocol override invoked by jar dispatch
get_host  # http.cookiejar protocol override invoked by jar dispatch
get_type  # http.cookiejar protocol override invoked by jar dispatch
github_app_auth_get_installation_token  # source_sync_runtime helper; no in-repo caller, kept pending removal decision
gone  # unused unpacked loop value in stale-runtime cleanup scan
googleSheetsBucketIntent  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsBucketIntentCounts  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsBucketIntentEvidence  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsBundleEvidence  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsBundleShape  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsBundleShapeCounts  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsGenericRoleGuardActive  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsRoleBucketAudit  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsRoleBucketAuditCounts  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsRoleBucketAuditEvidence  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsRoleBucketGuardBlockedCount  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsRoleBucketHistoricalCount  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsRoleBucketUnresolvedCount  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsWeakGroupingAudit  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsWeakGroupingAuditCounts  # contract/model field read as dict key or JSON; not an attribute read
googleSheetsWeakGroupingEvidence  # contract/model field read as dict key or JSON; not an attribute read
guardExamples  # contract/model field read as dict key or JSON; not an attribute read
guardReason  # contract/model field read as dict key or JSON; not an attribute read
handle_data  # HTMLParser callback invoked by parser
handle_endtag  # HTMLParser callback invoked by parser
handle_starttag  # HTMLParser callback invoked by parser
healthyButDeferredByAdapter  # contract/model field read as dict key or JSON; not an attribute read
healthyCount  # contract/model field read as dict key or JSON; not an attribute read
heartbeatAt  # contract/model field read as dict key or JSON; not an attribute read
heartbeat_task_run  # storage API method covered by tests outside vulture's src scan
highRiskReviewQueueCount  # contract/model field read as dict key or JSON; not an attribute read
historyEvents  # contract/model field read as dict key or JSON; not an attribute read
hotSourceCadenceMinutes  # contract/model field read as dict key or JSON; not an attribute read
identityQuality  # contract/model field read as dict key or JSON; not an attribute read
identityQualityCounts  # contract/model field read as dict key or JSON; not an attribute read
identityQualityEvidence  # contract/model field read as dict key or JSON; not an attribute read
identityShape  # contract/model field read as dict key or JSON; not an attribute read
identityShapeCounts  # contract/model field read as dict key or JSON; not an attribute read
ignoreCircuitBreaker  # contract/model field read as dict key or JSON; not an attribute read
includesFiles  # contract/model field read as dict key or JSON; not an attribute read
incomingJobLink  # contract/model field read as dict key or JSON; not an attribute read
incomingSource  # contract/model field read as dict key or JSON; not an attribute read
incomingSourceJobId  # contract/model field read as dict key or JSON; not an attribute read
incomingUrl  # contract/model field read as dict key or JSON; not an attribute read
inputCount  # contract/model field read as dict key or JSON; not an attribute read
isCustom  # contract/model field read as dict key or JSON; not an attribute read
is_public_job_url  # driven by URL normalization tests and corpus probe
jobKey  # contract/model field read as dict key or JSON; not an attribute read
keySalt  # contract/model field read as dict key or JSON; not an attribute read
lastActivityAt  # contract/model field read as dict key or JSON; not an attribute read
lastSeenAt  # contract/model field read as dict key or JSON; not an attribute read
last_run_id  # contract/model field read as dict key or JSON; not an attribute read
last_run_time  # contract/model field read as dict key or JSON; not an attribute read
last_success_at  # circuit-breaker state field also read as an instance attribute
lifecycleEvent  # contract/model field read as dict key or JSON; not an attribute read
lifecycleReason  # contract/model field read as dict key or JSON; not an attribute read
lifecycleStatus  # contract/model field read as dict key or JSON; not an attribute read
lifecycleUxReady  # contract/model field read as dict key or JSON; not an attribute read
likelyHistoricalCollisionCount  # contract/model field read as dict key or JSON; not an attribute read
likelyParserCategoryBucketCount  # contract/model field read as dict key or JSON; not an attribute read
load_known_collision_urls  # consumed by repo_health registry URL guardrail
load_rows_from_json  # consumed by scripts/location_unknown_country_manifest.py
locationDivergenceExamples  # contract/model field read as dict key or JSON; not an attribute read
locationSummary  # contract/model field read as dict key or JSON; not an attribute read
looks_like_terminal_report_text  # consumed by tests/test_report_history_slots.py
lossAccounting  # contract/model field read as dict key or JSON; not an attribute read
lowEvidenceSkipped  # contract/model field read as dict key or JSON; not an attribute read
maxPerDomain  # contract/model field read as dict key or JSON; not an attribute read
maxWorkers  # contract/model field read as dict key or JSON; not an attribute read
mergeGateTier  # contract/model field read as dict key or JSON; not an attribute read
mergeReason  # contract/model field read as dict key or JSON; not an attribute read
mergeReasonCounts  # contract/model field read as dict key or JSON; not an attribute read
mergedCount  # contract/model field read as dict key or JSON; not an attribute read
methodCounts  # contract/model field read as dict key or JSON; not an attribute read
model_config  # Pydantic model configuration attribute
monitorReviewQueueCount  # contract/model field read as dict key or JSON; not an attribute read
newCandidateCount  # contract/model field read as dict key or JSON; not an attribute read
newurl  # urllib redirect_request protocol parameter required by signature
nextAction  # contract/model field read as dict key or JSON; not an attribute read
nlCandidateCount  # contract/model field read as dict key or JSON; not an attribute read
node_tests_ok  # contract/model field read as dict key or JSON; not an attribute read
node_tests_status  # contract/model field read as dict key or JSON; not an attribute read
nonBlockingReason  # contract/model field read as dict key or JSON; not an attribute read
nonProviderIdentityEvidence  # contract/model field read as dict key or JSON; not an attribute read
nonProviderIdentityProvenance  # contract/model field read as dict key or JSON; not an attribute read
nonProviderIdentityProvenanceCounts  # contract/model field read as dict key or JSON; not an attribute read
nonProviderIdentityProvenanceEvidence  # contract/model field read as dict key or JSON; not an attribute read
nonzeroReviewQueueCauseCounts  # contract/model field read as dict key or JSON; not an attribute read
normalize_manual_promotion_rows  # consumed by wave-promotion scripts and tests outside vulture's src scan
notesUpdatedAt  # contract/model field read as dict key or JSON; not an attribute read
onlySources  # contract/model field read as dict key or JSON; not an attribute read
operatorReviewReason  # contract/model field read as dict key or JSON; not an attribute read
operatorReviewRecommendation  # contract/model field read as dict key or JSON; not an attribute read
outcomeStatus  # contract/model field read as dict key or JSON; not an attribute read
outcomeTimestamps  # contract/model field read as dict key or JSON; not an attribute read
outlierReason  # contract/model field read as dict key or JSON; not an attribute read
outlierReasonCounts  # contract/model field read as dict key or JSON; not an attribute read
outputCount  # contract/model field read as dict key or JSON; not an attribute read
ownerKind  # contract/model field read as dict key or JSON; not an attribute read
ownerPid  # contract/model field read as dict key or JSON; not an attribute read
parentRunId  # contract/model field read as dict key or JSON; not an attribute read
parentTaskType  # contract/model field read as dict key or JSON; not an attribute read
parse_jobposting_locations  # retained API compatibility symbol (previously re-exported via parsers.py)
patternProbeBacklog  # contract/model field read as dict key or JSON; not an attribute read
patternProbeBudgetEligibleCount  # contract/model field read as dict key or JSON; not an attribute read
patternProbeBudgetPerRun  # contract/model field read as dict key or JSON; not an attribute read
patternProbeBudgetPickedCount  # contract/model field read as dict key or JSON; not an attribute read
patternProbeBudgetSkippedCount  # contract/model field read as dict key or JSON; not an attribute read
patternProbeDeferredByTimeSliceCount  # contract/model field read as dict key or JSON; not an attribute read
patternProbeDoneCount  # contract/model field read as dict key or JSON; not an attribute read
patternProbeEstimatedRunsToClear  # contract/model field read as dict key or JSON; not an attribute read
patternProbeTimeBudgetSeconds  # contract/model field read as dict key or JSON; not an attribute read
patternProbeTimeSliceElapsedMs  # contract/model field read as dict key or JSON; not an attribute read
patternProbeTimeSliceExhausted  # contract/model field read as dict key or JSON; not an attribute read
patternProbeWaitingCount  # contract/model field read as dict key or JSON; not an attribute read
pendingReprobe  # contract/model field read as dict key or JSON; not an attribute read
phaseKey  # contract/model field read as dict key or JSON; not an attribute read
phaseLabel  # contract/model field read as dict key or JSON; not an attribute read
phaseTimestamps  # contract/model field read as dict key or JSON; not an attribute read
pipelinePhase  # contract/model field read as dict key or JSON; not an attribute read
plugin_family  # contract/model field read as dict key or JSON; not an attribute read
precommit_ok  # contract/model field read as dict key or JSON; not an attribute read
precommit_status  # contract/model field read as dict key or JSON; not an attribute read
primaryUrl  # contract/model field read as dict key or JSON; not an attribute read
probeFailed  # contract/model field read as dict key or JSON; not an attribute read
probeMissCount  # contract/model field read as dict key or JSON; not an attribute read
probeRatePct  # contract/model field read as dict key or JSON; not an attribute read
probe_rebranded_target  # consumed by tests/source_discovery/test_rebrand_detection.py
probedCandidateCount  # contract/model field read as dict key or JSON; not an attribute read
probedCount  # contract/model field read as dict key or JSON; not an attribute read
probedCountByStage  # contract/model field read as dict key or JSON; not an attribute read
profileId  # contract/model field read as dict key or JSON; not an attribute read
protocol_version  # BaseHTTPRequestHandler protocol class attribute
providerSourceJobIds  # contract/model field read as dict key or JSON; not an attribute read
providerSources  # contract/model field read as dict key or JSON; not an attribute read
providerStaticDisagreementBlockedCount  # contract/model field read as dict key or JSON; not an attribute read
providerStaticDisagreementCarriedCount  # contract/model field read as dict key or JSON; not an attribute read
providerStaticDisagreementClassificationCounts  # contract/model field read as dict key or JSON; not an attribute read
providerStaticDisagreementCount  # contract/model field read as dict key or JSON; not an attribute read
providerStaticDisagreementCounts  # contract/model field read as dict key or JSON; not an attribute read
providerStaticDisagreementCurrentRunCount  # contract/model field read as dict key or JSON; not an attribute read
providerStaticDisagreementExamples  # contract/model field read as dict key or JSON; not an attribute read
providerStaticDisagreementGateCounts  # contract/model field read as dict key or JSON; not an attribute read
providerStaticDisagreementWarningCount  # contract/model field read as dict key or JSON; not an attribute read
providerStaticOnly  # contract/model field read as dict key or JSON; not an attribute read
providerStaticTitleCompanyCollisionAuditCounts  # contract/model field read as dict key or JSON; not an attribute read
providerStaticTitleCompanyCollisionCounts  # contract/model field read as dict key or JSON; not an attribute read
providerStaticTitleCompanyCollisionExamples  # contract/model field read as dict key or JSON; not an attribute read
providerUrlHosts  # contract/model field read as dict key or JSON; not an attribute read
providerUrlPathPrefixes  # contract/model field read as dict key or JSON; not an attribute read
providerUrls  # contract/model field read as dict key or JSON; not an attribute read
py_tests_ok  # contract/model field read as dict key or JSON; not an attribute read
py_tests_status  # contract/model field read as dict key or JSON; not an attribute read
qualityScore  # contract/model field read as dict key or JSON; not an attribute read
queueFiltered  # contract/model field read as dict key or JSON; not an attribute read
queuedByAdapter  # contract/model field read as dict key or JSON; not an attribute read
queuedCandidateCount  # contract/model field read as dict key or JSON; not an attribute read
queuedCount  # contract/model field read as dict key or JSON; not an attribute read
queuedCountByStage  # contract/model field read as dict key or JSON; not an attribute read
queuedProviderCount  # contract/model field read as dict key or JSON; not an attribute read
queuedStaticCount  # contract/model field read as dict key or JSON; not an attribute read
recentEventCount  # contract/model field read as dict key or JSON; not an attribute read
recentEvents  # contract/model field read as dict key or JSON; not an attribute read
recentEventsTruncated  # contract/model field read as dict key or JSON; not an attribute read
reclassified_registry_row  # consumed by tools/coverage_source_refresh.py and tests
recommendedReviewAction  # contract/model field read as dict key or JSON; not an attribute read
redirect_request  # urllib HTTPRedirectHandler protocol override invoked by opener dispatch
registryWriteDedupe  # contract/model field read as dict key or JSON; not an attribute read
registryWriteDedupeByState  # contract/model field read as dict key or JSON; not an attribute read
registryWriteDedupeCount  # contract/model field read as dict key or JSON; not an attribute read
reminderAt  # contract/model field read as dict key or JSON; not an attribute read
removedAt  # contract/model field read as dict key or JSON; not an attribute read
reset_startup_work_budget  # test-facing budget reset consumed by bridge timing tests
reset_storage_metrics  # test-facing storage metrics reset outside vulture's src scan
resolve_url  # consumed by discovery tests and archive script
respectSourceCadence  # contract/model field read as dict key or JSON; not an attribute read
reviewEvidence  # contract/model field read as dict key or JSON; not an attribute read
reviewQueue  # contract/model field read as dict key or JSON; not an attribute read
reviewQueueCauseCounts  # contract/model field read as dict key or JSON; not an attribute read
reviewQueueCounts  # contract/model field read as dict key or JSON; not an attribute read
reviewState  # contract/model field read as dict key or JSON; not an attribute read
riskReasonCounts  # contract/model field read as dict key or JSON; not an attribute read
riskyMergeExampleCount  # contract/model field read as dict key or JSON; not an attribute read
riskyMergeExamples  # contract/model field read as dict key or JSON; not an attribute read
row_factory  # sqlite3 connection attribute consumed by stdlib/cursor factory
runId  # contract/model field read as dict key or JSON; not an attribute read
sampleLocations  # contract/model field read as dict key or JSON; not an attribute read
sampleSources  # contract/model field read as dict key or JSON; not an attribute read
sanitize_finalize_rows  # direct tests outside vulture's src scan
savedAt  # contract/model field read as dict key or JSON; not an attribute read
savedJobs  # contract/model field read as dict key or JSON; not an attribute read
schemaVersion  # contract/model field read as dict key or JSON; not an attribute read
sha256_bytes  # consumed by scripts/build_portable_exe.py and tests
sharedIdentifierTokens  # contract/model field read as dict key or JSON; not an attribute read
sharedPrimaryUrl  # contract/model field read as dict key or JSON; not an attribute read
sheetRoleBucketGuardBlockedCount  # contract/model field read as dict key or JSON; not an attribute read
sheetRoleBucketGuardBlockedSamples  # contract/model field read as dict key or JSON; not an attribute read
ship  # contract/model field read as dict key or JSON; not an attribute read
skipSuccessfulSources  # contract/model field read as dict key or JSON; not an attribute read
skippedDuplicateCount  # contract/model field read as dict key or JSON; not an attribute read
skippedInvalidCount  # contract/model field read as dict key or JSON; not an attribute read
skippedLowEvidenceProbeCount  # contract/model field read as dict key or JSON; not an attribute read
slowestAdapters  # contract/model field read as dict key or JSON; not an attribute read
smokeMode  # contract/model field read as dict key or JSON; not an attribute read
smoke_report  # contract/model field read as dict key or JSON; not an attribute read
socialEnabled  # contract/model field read as dict key or JSON; not an attribute read
sourceBundle  # contract/model field read as dict key or JSON; not an attribute read
sourceBundleCollisionCount  # contract/model field read as dict key or JSON; not an attribute read
sourceBundleComposition  # contract/model field read as dict key or JSON; not an attribute read
sourceBundleCount  # contract/model field read as dict key or JSON; not an attribute read
sourcePolicy  # contract/model field read as dict key or JSON; not an attribute read
sourcePolicyRecommendationPairs  # contract/model field read as dict key or JSON; not an attribute read
sourcePolicyReviewPairs  # contract/model field read as dict key or JSON; not an attribute read
sourceTtlMinutes  # contract/model field read as dict key or JSON; not an attribute read
source_run_summary  # storage API method covered by tests outside vulture's src scan
src_hash  # contract/model field read as dict key or JSON; not an attribute read
stageTimingsMs  # contract/model field read as dict key or JSON; not an attribute read
stageTop  # contract/model field read as dict key or JSON; not an attribute read
startedAt  # contract/model field read as dict key or JSON; not an attribute read
staticDetailConcurrency  # contract/model field read as dict key or JSON; not an attribute read
staticSourceJobIds  # contract/model field read as dict key or JSON; not an attribute read
staticSources  # contract/model field read as dict key or JSON; not an attribute read
staticUrlHosts  # contract/model field read as dict key or JSON; not an attribute read
staticUrlPathPrefixes  # contract/model field read as dict key or JSON; not an attribute read
staticUrls  # contract/model field read as dict key or JSON; not an attribute read
stop_idle_probe  # test-facing stop hook for the daemon idle probe
suppressedStaticByReason  # contract/model field read as dict key or JSON; not an attribute read
suppressedStaticByStage  # contract/model field read as dict key or JSON; not an attribute read
suppressedStaticCount  # contract/model field read as dict key or JSON; not an attribute read
survivedDedupeCountByStage  # contract/model field read as dict key or JSON; not an attribute read
suspectedCause  # contract/model field read as dict key or JSON; not an attribute read
sync_runs  # storage API method covered by tests outside vulture's src scan
systemActivityAt  # contract/model field read as dict key or JSON; not an attribute read
taEnvCandidateCount  # contract/model field read as dict key or JSON; not an attribute read
tag_names  # contract/model field read as dict key or JSON; not an attribute read
targetCompany  # contract/model field read as dict key or JSON; not an attribute read
targetJobLink  # contract/model field read as dict key or JSON; not an attribute read
targetLabel  # contract/model field read as dict key or JSON; not an attribute read
targetSource  # contract/model field read as dict key or JSON; not an attribute read
targetSourceJobId  # contract/model field read as dict key or JSON; not an attribute read
targetTitle  # contract/model field read as dict key or JSON; not an attribute read
targetUrl  # contract/model field read as dict key or JSON; not an attribute read
taskProgress  # contract/model field read as dict key or JSON; not an attribute read
taskType  # contract/model field read as dict key or JSON; not an attribute read
terminalize_task_run  # storage API method covered by tests outside vulture's src scan
titleCompanyPollutionSignals  # contract/model field read as dict key or JSON; not an attribute read
topFailures  # contract/model field read as dict key or JSON; not an attribute read
topMergedJobs  # contract/model field read as dict key or JSON; not an attribute read
topSourceBundleOutliers  # contract/model field read as dict key or JSON; not an attribute read
totalDurationMs  # contract/model field read as dict key or JSON; not an attribute read
totalRoleBucketCount  # contract/model field read as dict key or JSON; not an attribute read
trackingUpdatedAt  # contract/model field read as dict key or JSON; not an attribute read
transition_registry_to_retired  # consumed by tools/coverage_retire.py and tests
uniqueJobLinkCount  # contract/model field read as dict key or JSON; not an attribute read
unresolvedRoleBucketCount  # contract/model field read as dict key or JSON; not an attribute read
updatedAt  # contract/model field read as dict key or JSON; not an attribute read
updatedBy  # contract/model field read as dict key or JSON; not an attribute read
urlHostDiversity  # contract/model field read as dict key or JSON; not an attribute read
urlPathPrefixDiversity  # contract/model field read as dict key or JSON; not an attribute read
validationSkipped  # contract/model field read as dict key or JSON; not an attribute read
waitReason  # contract/model field read as dict key or JSON; not an attribute read
warningDetails  # contract/model field read as dict key or JSON; not an attribute read
whyBlocked  # contract/model field read as dict key or JSON; not an attribute read
windows_cache_dir  # consumed by desktop_app tests outside vulture's src scan
workItemCount  # contract/model field read as dict key or JSON; not an attribute read
workItemId  # contract/model field read as dict key or JSON; not an attribute read
workItems  # contract/model field read as dict key or JSON; not an attribute read
workItemsTruncated  # contract/model field read as dict key or JSON; not an attribute read
workType  # contract/model field read as dict key or JSON; not an attribute read
