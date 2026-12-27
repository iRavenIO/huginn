package driver

import "slices"

// Registry holds the drivers by name. The program makes one at start with every driver it has; this
// package cannot list them itself, since each of them imports it.
type Registry struct{ byName map[string]Driver }

// NewRegistry makes a registry. Two drivers of one name are a fault of the program.
func NewRegistry(drivers ...Driver) *Registry {
	r := &Registry{byName: map[string]Driver{}}
	for _, d := range drivers {
		if _, ok := r.byName[d.Name()]; ok {
			panic("driver: registered twice: " + d.Name())
		}
		r.byName[d.Name()] = d
	}
	return r
}

// Get returns the driver of a name.
func (r *Registry) Get(name string) (Driver, bool) {
	d, ok := r.byName[name]
	return d, ok
}

// Names returns the names in order.
func (r *Registry) Names() []string {
	out := make([]string, 0, len(r.byName))
	for n := range r.byName {
		out = append(out, n)
	}
	slices.Sort(out)
	return out
}

// ForDoor returns a driver that serves a door itself: the one that reads a caller's body and estimates it,
// whichever provider answers. The door "native" is of one driver and has none here.
func (r *Registry) ForDoor(door Door) (Driver, bool) {
	if door == DoorNative {
		return nil, false
	}
	for _, n := range r.Names() {
		if d := r.byName[n]; slices.Contains(d.Doors(), door) {
			return d, true
		}
	}
	return nil, false
}
