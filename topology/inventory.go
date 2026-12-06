package topology

import "fmt"

func ValidateSnapshotInventory(i Inventory) error {
	for name, a := range i.Agents {
		if name == "" {
			return fmt.Errorf("empty agent name")
		}
		if err := a.Chassis.Validate(); err != nil {
			return fmt.Errorf("agent %s: %w", name, err)
		}
	}
	return validateChassisRotations(i)
}
