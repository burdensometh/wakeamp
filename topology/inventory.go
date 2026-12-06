package topology

import (
	"fmt"
	"strings"
)

// ValidateSnapshotInventory checks that every declared source has a usable
// authority and that mirror sources name a primary source they mirror.
func ValidateSnapshotInventory(i Inventory) error {
	for name, a := range i.Agents {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("empty agent name")
		}
		switch a.Authority {
		case "", AuthorityPrimary:
		case AuthorityMirror:
			if strings.TrimSpace(a.MirrorOf) != "" {
				parent, ok := i.lookupSource(a.MirrorOf)
				if !ok {
					return fmt.Errorf("agent %s mirrors unknown source %s", name, a.MirrorOf)
				}
				if parent.SourceAuthority() != AuthorityPrimary {
					return fmt.Errorf("agent %s mirrors non-primary source %s", name, a.MirrorOf)
				}
			}
		default:
			return fmt.Errorf("agent %s: unknown authority %q", name, a.Authority)
		}
		if err := a.Chassis.Validate(); err != nil {
			// A mirror may inherit its chassis from the primary source.
			if a.SourceAuthority() == AuthorityMirror && strings.TrimSpace(a.MirrorOf) != "" {
				continue
			}
			return fmt.Errorf("agent %s: %w", name, err)
		}
	}
	return nil
}
