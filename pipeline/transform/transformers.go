package transform

import (
	"github.com/dop251/goja"
	"github.com/vnvo/prensio/pipeline/cdc_event"
)

func registerTransformers(vm *goja.Runtime) error {
	vm.Set("tObfString", tObfString)
	return nil
}

func tObfString(value string) string {
	return "****"
}

// FuncTransformer adapts a plain Go function to the Transform.Apply contract.
// It exists so tests and embedders can supply transform behaviour without
// spinning up the JavaScript runtime.
type FuncTransformer struct {
	fn func(e *cdc_event.CDCEvent) (int, error)
}

// NewFuncTransformer wraps fn.
func NewFuncTransformer(fn func(e *cdc_event.CDCEvent) (int, error)) *FuncTransformer {
	return &FuncTransformer{fn: fn}
}

// Apply implements the engine's Transformer interface.
func (t *FuncTransformer) Apply(e *cdc_event.CDCEvent) (int, error) {
	return t.fn(e)
}
