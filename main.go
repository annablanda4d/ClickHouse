package main

import (
	"errors"
	"fmt"
)

// Replica represents a database replica status and configuration.
type Replica struct {
	Name             string
	IsActive         bool  // Active in ZooKeeper/Keeper
	IsReadOnly       bool  // Storage engine read-only status
	IsRecovery       bool  // Actively undergoing recovery/sync
	ReplicationDelay int64 // Current replication delay in seconds
}

// Settings represents the configuration settings for distributed queries.
type Settings struct {
	MaxReplicaDelayForDistributedQueries         int64
	FallbackToStaleReplicasForDistributedQueries bool
	SkipUnavailableShards                        int
}

// Shard represents a collection of replicas.
type Shard struct {
	ID       int
	Replicas []*Replica
}

var (
	ErrReplicaIsNotInSync              = errors.New("REPLICA_IS_NOT_IN_SYNC")
	ErrCannotReadFromRecoveringReplica = errors.New("CANNOT_READ_FROM_RECOVERING_REPLICA")
	ErrNoAvailableReplicas             = errors.New("no available replicas")
)

// IsHealthy evaluates if a replica is healthy and ready to serve queries based on settings.
func (r *Replica) IsHealthy(settings Settings) bool {
	if !r.IsActive {
		return false
	}

	// If the replica is in recovery or read-only mode, it is not healthy
	// unless fallback_to_stale_replicas_for_distributed_queries is enabled.
	if r.IsRecovery || r.IsReadOnly {
		if !settings.FallbackToStaleReplicasForDistributedQueries {
			return false
		}
	}

	// If replication delay exceeds the threshold, it is considered stale/unhealthy
	// unless fallback_to_stale_replicas_for_distributed_queries is enabled.
	if settings.MaxReplicaDelayForDistributedQueries > 0 && r.ReplicationDelay > settings.MaxReplicaDelayForDistributedQueries {
		if !settings.FallbackToStaleReplicasForDistributedQueries {
			return false
		}
	}

	return true
}

// SelectReplica selects a healthy replica from the shard.
func SelectReplica(shard Shard, settings Settings) (*Replica, error) {
	var recoveringCount int

	for _, r := range shard.Replicas {
		if r.IsRecovery || r.IsReadOnly {
			recoveringCount++
		}
		if r.IsHealthy(settings) {
			return r, nil
		}
	}

	// If no healthy replica is found and there are recovering replicas,
	// return a specific error indicating recovery state.
	if recoveringCount > 0 && !settings.FallbackToStaleReplicasForDistributedQueries {
		return nil, ErrCannotReadFromRecoveringReplica
	}

	return nil, ErrNoAvailableReplicas
}

// ExecuteDistributedQuery simulates executing a query across multiple shards.
func ExecuteDistributedQuery(shards []Shard, settings Settings) error {
	for _, shard := range shards {
		_, err := SelectReplica(shard, settings)
		if err != nil {
			if settings.SkipUnavailableShards == 1 {
				fmt.Printf("Shard %d is unavailable, skipping due to skip_unavailable_shards=1\n", shard.ID)
				continue
			}
			return fmt.Errorf("query failed on shard %d: %w", shard.ID, err)
		}
		fmt.Printf("Shard %d: successfully routed to a healthy replica\n", shard.ID)
	}
	return nil
}

func main() {
	fmt.Println("Starting Distributed Query Replica Recovery Routing Simulation...")

	// Setup: 1 shard with 2 replicas
	replicaA := &Replica{
		Name:             "replica_a",
		IsActive:         true,
		IsReadOnly:       false,
		IsRecovery:       false,
		ReplicationDelay: 0,
	}

	replicaB := &Replica{
		Name:             "replica_b",
		IsActive:         true,
		IsReadOnly:       true, // Undergoing recovery
		IsRecovery:       true,
		ReplicationDelay: 3600, // High replication delay
	}

	shard := Shard{
		ID:       1,
		Replicas: []*Replica{replicaA, replicaB},
	}

	// Scenario 1: Healthy replica A is available, replica B is recovering.
	// Query should route to replica A.
	settings := Settings{
		MaxReplicaDelayForDistributedQueries:         30,
		FallbackToStaleReplicasForDistributedQueries: false,
		SkipUnavailableShards:                        0,
	}

	fmt.Println("\n--- Scenario 1: One healthy replica, one recovering replica ---")
	err := ExecuteDistributedQuery([]Shard{shard}, settings)
	if err != nil {
		fmt.Printf("Scenario 1 Failed: %v\n", err)
	}

	// Scenario 2: Only recovering replica B is available.
	// With fallback_to_stale_replicas_for_distributed_queries = false and skip_unavailable_shards = 0,
	// the query must fail with ErrCannotReadFromRecoveringReplica.
	shardOnlyB := Shard{
		ID:       2,
		Replicas: []*Replica{replicaB},
	}

	fmt.Println("\n--- Scenario 2: Only recovering replica available (skip_unavailable_shards = 0) ---")
	err = ExecuteDistributedQuery([]Shard{shardOnlyB}, settings)
	if err != nil {
		fmt.Printf("Scenario 2 expected failure: %v\n", err)
	} else {
		fmt.Println("Scenario 2 unexpectedly succeeded!")
	}

	// Scenario 3: Only recovering replica B is available, but skip_unavailable_shards = 1.
	// The query should skip the shard and succeed.
	settingsSkip := Settings{
		MaxReplicaDelayForDistributedQueries:         30,
		FallbackToStaleReplicasForDistributedQueries: false,
		SkipUnavailableShards:                        1,
	}

	fmt.Println("\n--- Scenario 3: Only recovering replica available (skip_unavailable_shards = 1) ---")
	err = ExecuteDistributedQuery([]Shard{shardOnlyB}, settingsSkip)
	if err != nil {
		fmt.Printf("Scenario 3 unexpectedly failed: %v\n", err)
	} else {
		fmt.Println("Scenario 3 succeeded (shard skipped successfully).")
	}
}
