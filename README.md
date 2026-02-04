# Project Structure

## Nosql_project/
├── nosql_kvstore/              # Core package
│   ├── __init__.py             # Package exports
│   ├── __main__.py             # Entry: python -m nosql_kvstore
│   ├── protocol.py             # Length-prefixed JSON over TCP
│   ├── wal.py                  # Write-Ahead Log (fsync'd, transactional)
│   ├── storage.py              # Storage engine (WAL + JSON snapshot)
│   ├── server.py               # TCP server (SET/GET/DELETE/BULK_SET)
│   ├── client.py               # Client class (Get/Set/Delete/BulkSet)
│   ├── cluster/                # Primary-secondary replication
│   │   ├── election.py         # Bully-algorithm leader election
│   │   └── node.py             # ClusterNode with replication
│   ├── masterless/             # Masterless replication
│   │   └── node.py             # LWW gossip-based node
│   └── index/                  # Secondary indexes
│       ├── value_index.py      # Value-based index (exact + range)
│       ├── inverted.py         # Inverted index (full-text search)
│       └── embedding.py        # Word embedding index (semantic search)
├── tests/                      # 57 tests, all passing
│   ├── conftest.py             # Fixtures: server lifecycle, free ports
│   ├── test_basic.py           # CRUD: Set→Get, Delete, overwrite, bulk
│   ├── test_persistence.py     # Graceful restart + kill -9 recovery
│   ├── test_acid.py            # Atomicity, Isolation, Durability
│   ├── test_durability.py      # Writer+killer threads, 100% durability
│   ├── test_cluster.py         # Replication, election, data survival
│   ├── test_masterless.py      # Gossip propagation, node failure, LWW
│   └── test_index.py           # Value, inverted, embedding indexes
├── benchmarks/
│   ├── bench_throughput.py     # Writes/sec at varying data sizes
│   └── bench_durability.py     # Kill-recovery durability measurement
├── run_server.py               # Standalone server launcher
├── run_cluster.py              # 3-node cluster launcher
├── run_masterless.py           # 3-node masterless launcher
├── requirements.txt            # pytest
└── pytest.ini                  # Test configuration

### Key Design Decisions

Feature	    Implementation

Durability	WAL with fsync() before every acknowledgment. 100% durability verified.
Atomicity	BulkSet wraps all ops in a single WAL transaction (txn_start/txn_commit). Uncommitted txns are skipped on replay.
Isolation	threading.RLock on storage — concurrent bulk sets on same keys are serialized.
Debug mode	_save() randomly skips snapshot (1% chance) when debug=True, but WAL always writes synchronously.
Cluster	Primary-secondary with Bully election. Primary replicates to secondaries. Secondaries reject client writes.
Masterless	All nodes accept writes. Gossip propagation every 500ms. LWW conflict resolution with Lamport timestamps.
Indexes	Value index (sorted list + bisect), inverted index (word→keys map), embedding index (character trigram hashing + cosine similarity).
Running

# Standalone server
py run_server.py --port 7000

# 3-node cluster
py run_cluster.py

# 3-node masterless
py run_masterless.py

# Tests (57 tests, all pass)
py -m pytest tests/ -v

# Benchmarks
py -m benchmarks.bench_throughput
py -m benchmarks.bench_durability

## Runs
###
PS C:\Users\amrka\Desktop\Nosql_project> py -m pytest tests/ -v
=================================================== test session starts ====================================================
platform win32 -- Python 3.9.13, pytest-8.4.2, pluggy-1.6.0 -- C:\Users\amrka\AppData\Local\Programs\Python\Python39\python.exe
cachedir: .pytest_cache
rootdir: C:\Users\amrka\Desktop\Nosql_project
configfile: pytest.ini
plugins: anyio-4.12.1, langsmith-0.4.37, cov-7.0.0
collected 57 items                                                                                                          

tests/test_acid.py::TestAtomicity::test_bulk_set_kill_all_or_nothing PASSED                                           [  1%]
tests/test_acid.py::TestIsolation::test_concurrent_bulk_set_same_keys PASSED                                          [  3%]
tests/test_acid.py::TestIsolation::test_concurrent_individual_sets PASSED                                             [  5%]
tests/test_acid.py::TestDurability::test_acknowledged_writes_survive PASSED                                           [  7%]
tests/test_acid.py::TestBulkSetKillAtomicity::test_bulk_write_kill_random PASSED                                      [  8%]
tests/test_basic.py::TestSetGet::test_set_and_get_string PASSED                                                       [ 10%]
tests/test_basic.py::TestSetGet::test_set_and_get_number PASSED                                                       [ 12%]
tests/test_basic.py::TestSetGet::test_set_and_get_dict PASSED                                                         [ 14%]
tests/test_basic.py::TestSetGet::test_set_and_get_empty_string PASSED                                                 [ 15%]
tests/test_basic.py::TestSetGet::test_set_and_get_boolean PASSED                                                      [ 17%]
tests/test_basic.py::TestSetGet::test_set_and_get_null PASSED                                                         [ 19%]
tests/test_basic.py::TestSetDeleteGet::test_set_delete_get PASSED                                                     [ 21%]
tests/test_basic.py::TestSetDeleteGet::test_delete_returns_false_for_missing PASSED                                   [ 22%]
tests/test_basic.py::TestGetWithoutSet::test_get_nonexistent PASSED                                                   [ 24%]
tests/test_basic.py::TestGetWithoutSet::test_get_multiple_nonexistent PASSED                                          [ 26%]
tests/test_basic.py::TestSetSameKeyTwice::test_overwrite_value PASSED                                                 [ 28%]
tests/test_basic.py::TestSetSameKeyTwice::test_overwrite_with_different_type PASSED                                   [ 29%]
tests/test_basic.py::TestBulkSet::test_bulk_set_and_get PASSED                                                        [ 31%]
tests/test_basic.py::TestBulkSet::test_bulk_set_overwrites PASSED                                                     [ 33%]
tests/test_basic.py::TestBulkSet::test_bulk_set_large PASSED                                                          [ 35%]
tests/test_basic.py::TestPing::test_ping PASSED                                                                       [ 36%]
tests/test_cluster.py::TestClusterReplication::test_write_read_primary PASSED                                         [ 38%]
tests/test_cluster.py::TestClusterReplication::test_secondary_rejects_writes PASSED                                   [ 40%]
tests/test_cluster.py::TestClusterElection::test_election_on_primary_failure PASSED                                   [ 42%]
tests/test_cluster.py::TestClusterDataSurvival::test_data_on_secondary_after_primary_death PASSED                     [ 43%]
tests/test_durability.py::TestDurabilityUnderKill::test_durability_percentage PASSED                                  [ 45%]
tests/test_durability.py::TestDurabilityUnderKill::test_repeated_kill_durability PASSED                               [ 47%]
tests/test_index.py::TestValueIndex::test_exact_search PASSED                                                         [ 49%] 
tests/test_index.py::TestValueIndex::test_search_no_match PASSED                                                      [ 50%] 
tests/test_index.py::TestValueIndex::test_range_search PASSED                                                         [ 52%] 
tests/test_index.py::TestValueIndex::test_update_value PASSED                                                         [ 54%] 
tests/test_index.py::TestValueIndex::test_remove PASSED                                                               [ 56%] 
tests/test_index.py::TestValueIndex::test_build_from_data PASSED                                                      [ 57%] 
tests/test_index.py::TestInvertedIndex::test_single_word_search PASSED                                                [ 59%] 
tests/test_index.py::TestInvertedIndex::test_multi_word_and_search PASSED                                             [ 61%] 
tests/test_index.py::TestInvertedIndex::test_multi_word_or_search PASSED                                              [ 63%] 
tests/test_index.py::TestInvertedIndex::test_prefix_search PASSED                                                     [ 64%] 
tests/test_index.py::TestInvertedIndex::test_update_document PASSED                                                   [ 66%] 
tests/test_index.py::TestInvertedIndex::test_remove_document PASSED                                                   [ 68%] 
tests/test_index.py::TestInvertedIndex::test_case_insensitive PASSED                                                  [ 70%] 
tests/test_index.py::TestInvertedIndex::test_build_from_data PASSED                                                   [ 71%] 
tests/test_index.py::TestEmbeddingIndex::test_similar_texts_rank_higher PASSED                                        [ 73%]
tests/test_index.py::TestEmbeddingIndex::test_exact_match_highest_score PASSED                                        [ 75%] 
tests/test_index.py::TestEmbeddingIndex::test_embedding_dimension PASSED                                              [ 77%] 
tests/test_index.py::TestEmbeddingIndex::test_cosine_similarity_same_text PASSED                                      [ 78%] 
tests/test_index.py::TestEmbeddingIndex::test_cosine_similarity_different_texts PASSED                                [ 80%] 
tests/test_index.py::TestEmbeddingIndex::test_remove_from_index PASSED                                                [ 82%] 
tests/test_index.py::TestEmbeddingIndex::test_build_from_data PASSED                                                  [ 84%] 
tests/test_masterless.py::TestMasterlessReplication::test_write_propagation PASSED                                    [ 85%]
tests/test_masterless.py::TestMasterlessReplication::test_all_nodes_accept_writes PASSED                              [ 87%]
tests/test_masterless.py::TestMasterlessNodeFailure::test_write_after_node_failure PASSED                             [ 89%]
tests/test_masterless.py::TestMasterlessConflictResolution::test_lww_conflict PASSED                                  [ 91%]
tests/test_persistence.py::TestGracefulRestart::test_set_exit_get PASSED                                              [ 92%]
tests/test_persistence.py::TestGracefulRestart::test_bulk_set_exit_get PASSED                                         [ 94%]
tests/test_persistence.py::TestHardKillRestart::test_set_kill_get PASSED                                              [ 96%]
tests/test_persistence.py::TestHardKillRestart::test_multiple_writes_kill_get PASSED                                  [ 98%]
tests/test_persistence.py::TestHardKillRestart::test_overwrite_kill_get PASSED                                        [100%]

============================================== 57 passed in 78.59s (0:01:18)=============================================== 


####
PS C:\Users\amrka\Desktop\Nosql_project> py -m benchmarks.bench_throughput
======================================================================
KV STORE WRITE THROUGHPUT BENCHMARK
======================================================================

--- Individual SET Throughput ---
  Pre-populated |     Writes |   Writes/sec
---------------------------------------------
              0 |      1,000 |        311.7
          1,000 |      1,000 |        245.4
         10,000 |      1,000 |         82.5
         50,000 |      1,000 |         22.0

--- Bulk SET Throughput (batch_size=100) ---
  Pre-populated |     Writes |   Writes/sec
---------------------------------------------
              0 |      5,000 |     17,836.1
          1,000 |      5,000 |     16,034.1
         10,000 |      5,000 |      7,526.2
         50,000 |      5,000 |      2,137.8

--- GET Throughput ---
     100 keys →    8,511.9 reads/sec
   1,000 keys →    7,788.4 reads/sec
  10,000 keys →    8,402.2 reads/sec

======================================================================
BENCHMARK COMPLETE
======================================================================

#####
PS C:\Users\amrka\Desktop\Nosql_project> py -m benchmarks.bench_durability
======================================================================
KV STORE DURABILITY BENCHMARK
======================================================================
Rounds: 5
Method: Write continuously → kill -9 → restart → check

  Round 1: ack=  601, survived=  601, lost=  0, durability=100.0%
  Round 2: ack=  649, survived=  649, lost=  0, durability=100.0%
  Round 3: ack=  214, survived=  214, lost=  0, durability=100.0%
  Round 4: ack=  487, survived=  487, lost=  0, durability=100.0%
  Round 5: ack=  673, survived=  673, lost=  0, durability=100.0%

----------------------------------------------------------------------
OVERALL: acknowledged=2624, survived=2624, lost=0
DURABILITY: 100.00%
======================================================================

======================================================================
DURABILITY BENCHMARK (DEBUG MODE - simulated save failures)
======================================================================
In debug mode, snapshot saves randomly fail 1% of the time.
WAL is always written synchronously.

  Round 1: ack=271, survived=271, lost=0, durability=100.0%
  Round 2: ack=249, survived=249, lost=0, durability=100.0%
  Round 3: ack=167, survived=167, lost=0, durability=100.0%

OVERALL DEBUG MODE DURABILITY: 100.00%
(100% expected because WAL is always synchronous)
======================================================================