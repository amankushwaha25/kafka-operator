package controller

import "slices"

// diffConfig works out which topic configs to change in Kafka.
//
//   - desired: spec.config, what the user wants.
//   - current: the topic-level configs Kafka has now.
//   - managed: status.managedConfigKeys, the keys this operator set last time.
//
// It returns:
//
//   - set:    keys whose desired value is missing or different in Kafka.
//   - remove: keys the operator set before that are no longer in spec.config.
//
// Keys that someone else set and the operator never managed are left alone.
func diffConfig(desired, current map[string]string, managed []string) (set map[string]string, remove []string) {
	set = map[string]string{}
	for key, want := range desired {
		have, exists := current[key]
		if !exists || have != want {
			set[key] = want
		}
	}

	for _, key := range managed {
		_, stillWanted := desired[key]
		_, inKafka := current[key]
		if !stillWanted && inKafka {
			remove = append(remove, key)
		}
	}
	slices.Sort(remove) // same order every run, which makes logs and tests stable

	return set, remove
}
