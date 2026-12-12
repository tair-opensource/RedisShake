package filter

import (
	"reflect"
	"sync"
	"testing"

	"RedisShake/internal/entry"

	lua "github.com/yuin/gopher-lua"
)

func runtimeWithReusedState(t *testing.T, script string) (*Runtime, *lua.LState) {
	t.Helper()
	runtime := NewFunctionFilter(script)
	// Reuse a real state from the production factory deterministically. A pool
	// may otherwise replace its state during garbage collection or scheduling.
	state := runtime.luaVMPool.New().(*lua.LState)
	t.Cleanup(state.Close)
	runtime.luaVMPool = &sync.Pool{
		New: func() interface{} { return state },
	}
	return runtime, state
}

func parsedFunctionEntry(key, value string) *entry.Entry {
	e := &entry.Entry{DbId: 2, Argv: []string{"SET", key, value}}
	e.Parse()
	return e
}

func TestRunFunctionDiscardsReturnValues(t *testing.T) {
	tests := []struct {
		name   string
		script string
		emits  bool
	}{
		{"no_returns", "shake.call(DB, ARGV)", true},
		{"scalar", "shake.call(DB, ARGV); return 'done'", true},
		{"nil", "shake.call(DB, ARGV); return nil", true},
		{"arguments", "shake.call(DB, ARGV); return ARGV", true},
		{"multiple_values", "shake.call(DB, ARGV); return DB, CMD, KEYS, ARGV", true},
		{"return_without_emission", "return ARGV", false},
		{"early_return", "return", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runtime, state := runtimeWithReusedState(t, test.script)
			for _, key := range []string{"first", "second", "third"} {
				e := parsedFunctionEntry(key, "value")
				got := runtime.RunFunction(e)
				if !test.emits {
					if len(got) != 0 {
						t.Fatalf("return values emitted commands: %v", got)
					}
					continue
				}
				if len(got) != 1 || got[0].DbId != e.DbId || !reflect.DeepEqual(got[0].Argv, e.Argv) {
					t.Fatalf("emitted command changed: got %v, want %v", got, e)
				}
			}
			if top := state.GetTop(); top != 0 {
				t.Fatalf("recycled Lua state retains %d ignored return values", top)
			}
		})
	}
}

func TestRunFunctionPreservesMultipleEmissions(t *testing.T) {
	runtime, state := runtimeWithReusedState(t, `
		shake.call(DB, ARGV)
		shake.call(DB + 1, {"SET", KEYS[1] .. ":copy", ARGV[3]})
	`)
	e := parsedFunctionEntry("key", "value")
	got := runtime.RunFunction(e)
	if len(got) != 2 {
		t.Fatalf("got %d commands, want 2", len(got))
	}
	if got[0].DbId != 2 || !reflect.DeepEqual(got[0].Argv, e.Argv) {
		t.Fatalf("first emitted command changed: %v", got[0])
	}
	if got[1].DbId != 3 || !reflect.DeepEqual(got[1].Argv, []string{"SET", "key:copy", "value"}) {
		t.Fatalf("second emitted command changed: %v", got[1])
	}
	if state.GetTop() != 0 {
		t.Fatalf("recycled Lua state retains %d values", state.GetTop())
	}
}

func TestRunFunctionPreservesScriptGlobals(t *testing.T) {
	runtime, state := runtimeWithReusedState(t, `
		counter = (counter or 0) + 1
		shake.call(DB, {"SET", KEYS[1], tostring(counter)})
	`)
	for _, value := range []string{"1", "2", "3"} {
		got := runtime.RunFunction(parsedFunctionEntry("key", "unused"))
		if len(got) != 1 || !reflect.DeepEqual(got[0].Argv, []string{"SET", "key", value}) {
			t.Fatalf("script global changed: got %v, want counter %s", got, value)
		}
	}
	if state.GetTop() != 0 {
		t.Fatalf("recycled Lua state retains %d values", state.GetTop())
	}
}

func TestNilFunctionRuntimePreservesOriginalEntry(t *testing.T) {
	var runtime *Runtime
	e := parsedFunctionEntry("key", "value")
	got := runtime.RunFunction(e)
	if len(got) != 1 || got[0] != e {
		t.Fatalf("nil runtime changed the original entry: %v", got)
	}
}
