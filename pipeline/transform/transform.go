package transform

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/dop251/goja"
	"github.com/pingcap/errors"
	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
	"github.com/vnvo/prensio/pipeline/cdc_event"
)

const (
	ACTION_CONT = iota
	ACTION_DROP
)

type Transform struct {
	rules *[]rule
}

type rule struct {
	name    string
	schemaP *regexp.Regexp
	tableP  *regexp.Regexp
	tFunc   string
	runtime *goja.Runtime
}

func NewTransform(conf *config.CDCConfig) (*Transform, error) {

	rules := make([]rule, 0)

	for _, rconf := range conf.TransformRules {
		ms, err := regexp.Compile(rconf.MatchSchema)
		if err != nil {
			return nil, err
		}

		mt, err := regexp.Compile(rconf.MatchTable)
		if err != nil {
			return nil, err
		}

		vm, err := getTransformRuntime(rconf.Name, rconf.TransformFunc)
		if err != nil {
			return nil, fmt.Errorf("transform rule %q: %w", rconf.Name, err)
		}

		tRule := rule{
			name:    rconf.Name,
			schemaP: ms,
			tableP:  mt,
			tFunc:   rconf.TransformFunc,
			runtime: vm,
		}

		rules = append(rules, tRule)
	}

	return &Transform{rules: &rules}, nil
}

func getTransformRuntime(ruleName string, transformFunc string) (*goja.Runtime, error) {
	log.Infof("creating transformer runtime for: %s, %v", ruleName, transformFunc)
	if len(strings.TrimSpace(transformFunc)) == 0 {
		log.Info("no transform func is provided, skipping ...")
		return nil, nil
	}

	vm := goja.New()

	vm.SetFieldNameMapper(goja.TagFieldNameMapper("json", true))
	vm.Set("ACTION_DROP", ACTION_DROP)
	vm.Set("ACTION_CONT", ACTION_CONT)
	if err := registerTransformers(vm); err != nil {
		return nil, err
	}

	// Compile explicitly instead of goja.MustCompile so a syntax error is
	// returned to the pipeline constructor. A broken transform configuration
	// must fail that one pipeline (the manager logs and skips it), never panic
	// the whole process and take the other pipelines down with it.
	if _, err := goja.Compile("", transformFunc, false); err != nil {
		return nil, fmt.Errorf("compile script: %w", err)
	}

	if _, err := vm.RunString(transformFunc); err != nil {
		return nil, fmt.Errorf("load script: %w", err)
	}

	if _, ok := goja.AssertFunction(vm.Get("transform")); !ok {
		return nil, fmt.Errorf("script must define a callable transform(cdc_event) function")
	}

	return vm, nil
}

func (t *Transform) Apply(e *cdc_event.CDCEvent) (int, error) {
	verdict := ACTION_CONT
	var err error

	for _, rule := range *t.rules {
		verdict, err = rule.ApplyRule(e)
		log.Debugf("verdict=%d", verdict)
		if err != nil {
			return verdict, errors.Errorf("rule=%s %s", rule.name, err)
		}
		if verdict == ACTION_DROP {
			log.Info("ACTION_DROP, dropping the event.")
			return verdict, nil
		}
	}

	return verdict, nil
}

func (tr *rule) ApplyRule(e *cdc_event.CDCEvent) (int, error) {
	log.Debugf(
		"[%s] transform. rule-name: %s, match-schema: %s, event-schema: %s, match-table: %s, event-table: %s",
		e.Meta.Pipeline,
		tr.name,
		tr.schemaP.String(),
		e.Schema,
		tr.tableP.String(),
		e.Table,
	)

	if tr.runtime == nil {
		return ACTION_CONT, nil
	}

	if tr.schemaP.MatchString(e.Schema) && tr.tableP.MatchString(e.Table) {
		log.Debug("must apply: true")

		vm := tr.runtime
		tFunc, ok := goja.AssertFunction(vm.Get("transform"))
		if !ok {
			log.Errorf("no 'transform' function found in the script")
			return 0, fmt.Errorf("'transform' function not found. rule=%s", tr.name)
		}

		verdict, err := tFunc(goja.Undefined(), vm.ToValue(e))
		if err != nil {
			log.Errorf("[%s] transform error: %s", e.Meta.Pipeline, err)
			return 0, err
		}

		return exportVerdict(verdict), nil
	}

	log.Debug("must apply: false")
	return ACTION_CONT, nil
}

// exportVerdict converts the script's return value into an action constant.
// goja returns numbers as int64 (or float64 if the script wrote a literal with
// a decimal point), so a bare type assertion would panic on a legitimate
// script. Any unrecognised value is treated as ACTION_CONT, matching the
// existing "continue unless told to drop" behaviour.
func exportVerdict(v goja.Value) int {
	if v == nil {
		return ACTION_CONT
	}
	switch n := v.Export().(type) {
	case int64:
		return int(n)
	case int:
		return n
	case float64:
		return int(n)
	default:
		log.Warnf("transform returned a non-numeric verdict %v; treating as ACTION_CONT", v)
		return ACTION_CONT
	}
}
