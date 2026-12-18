// Code generated DO NOT EDIT

package cmds

type Discard Incomplete

func (b Builder) Discard() (c Discard) {
	c = Discard{cs: get(), ks: b.ks}
	c.cs.s = append(c.cs.s, "DISCARD")
	return c
}

func (c Discard) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type Exec Incomplete

func (b Builder) Exec() (c Exec) {
	c = Exec{cs: get(), ks: b.ks}
	c.cs.s = append(c.cs.s, "EXEC")
	return c
}

func (c Exec) Ifeq(key string) ExecIfeqIfeq {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "IFEQ", key)
	return (ExecIfeqIfeq)(c)
}

func (c Exec) Ifne(key string) ExecIfneIfne {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "IFNE", key)
	return (ExecIfneIfne)(c)
}

func (c Exec) Nx(key string) ExecNx {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "NX", key)
	return (ExecNx)(c)
}

func (c Exec) Xx(key string) ExecXx {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "XX", key)
	return (ExecXx)(c)
}

func (c Exec) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type ExecIfeqIfeq Incomplete

func (c ExecIfeqIfeq) Value(value string) ExecIfeqValue {
	c.cs.s = append(c.cs.s, value)
	return (ExecIfeqValue)(c)
}

type ExecIfeqValue Incomplete

func (c ExecIfeqValue) Ifeq(key string) ExecIfeqIfeq {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "IFEQ", key)
	return (ExecIfeqIfeq)(c)
}

func (c ExecIfeqValue) Ifne(key string) ExecIfneIfne {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "IFNE", key)
	return (ExecIfneIfne)(c)
}

func (c ExecIfeqValue) Nx(key string) ExecNx {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "NX", key)
	return (ExecNx)(c)
}

func (c ExecIfeqValue) Xx(key string) ExecXx {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "XX", key)
	return (ExecXx)(c)
}

func (c ExecIfeqValue) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type ExecIfneIfne Incomplete

func (c ExecIfneIfne) Value(value string) ExecIfneValue {
	c.cs.s = append(c.cs.s, value)
	return (ExecIfneValue)(c)
}

type ExecIfneValue Incomplete

func (c ExecIfneValue) Ifeq(key string) ExecIfeqIfeq {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "IFEQ", key)
	return (ExecIfeqIfeq)(c)
}

func (c ExecIfneValue) Ifne(key string) ExecIfneIfne {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "IFNE", key)
	return (ExecIfneIfne)(c)
}

func (c ExecIfneValue) Nx(key string) ExecNx {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "NX", key)
	return (ExecNx)(c)
}

func (c ExecIfneValue) Xx(key string) ExecXx {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "XX", key)
	return (ExecXx)(c)
}

func (c ExecIfneValue) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type ExecNx Incomplete

func (c ExecNx) Ifeq(key string) ExecIfeqIfeq {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "IFEQ", key)
	return (ExecIfeqIfeq)(c)
}

func (c ExecNx) Ifne(key string) ExecIfneIfne {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "IFNE", key)
	return (ExecIfneIfne)(c)
}

func (c ExecNx) Nx(key string) ExecNx {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "NX", key)
	return c
}

func (c ExecNx) Xx(key string) ExecXx {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "XX", key)
	return (ExecXx)(c)
}

func (c ExecNx) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type ExecXx Incomplete

func (c ExecXx) Ifeq(key string) ExecIfeqIfeq {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "IFEQ", key)
	return (ExecIfeqIfeq)(c)
}

func (c ExecXx) Ifne(key string) ExecIfneIfne {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "IFNE", key)
	return (ExecIfneIfne)(c)
}

func (c ExecXx) Nx(key string) ExecNx {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "NX", key)
	return (ExecNx)(c)
}

func (c ExecXx) Xx(key string) ExecXx {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, "XX", key)
	return c
}

func (c ExecXx) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type Multi Incomplete

func (b Builder) Multi() (c Multi) {
	c = Multi{cs: get(), ks: b.ks}
	c.cs.s = append(c.cs.s, "MULTI")
	return c
}

func (c Multi) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type Unwatch Incomplete

func (b Builder) Unwatch() (c Unwatch) {
	c = Unwatch{cs: get(), ks: b.ks}
	c.cs.s = append(c.cs.s, "UNWATCH")
	return c
}

func (c Unwatch) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type Watch Incomplete

func (b Builder) Watch() (c Watch) {
	c = Watch{cs: get(), ks: b.ks}
	c.cs.s = append(c.cs.s, "WATCH")
	return c
}

func (c Watch) Key(key ...string) WatchKey {
	if c.ks&NoSlot == NoSlot {
		for _, k := range key {
			c.ks = NoSlot | slot(k)
			break
		}
	} else {
		for _, k := range key {
			c.ks = check(c.ks, slot(k))
		}
	}
	c.cs.s = append(c.cs.s, key...)
	return (WatchKey)(c)
}

type WatchKey Incomplete

func (c WatchKey) Key(key ...string) WatchKey {
	if c.ks&NoSlot == NoSlot {
		for _, k := range key {
			c.ks = NoSlot | slot(k)
			break
		}
	} else {
		for _, k := range key {
			c.ks = check(c.ks, slot(k))
		}
	}
	c.cs.s = append(c.cs.s, key...)
	return c
}

func (c WatchKey) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}
