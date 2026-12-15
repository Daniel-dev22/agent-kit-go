package logtail

import "github.com/Daniel-dev22/agent-kit-go/logtemplate"

// The template normaliser lives in the std-only logtemplate package so a
// consumer that needs only the templates does not import this package's
// storage dependency (and its golang.org/x/sys closure). These re-exports keep
// the v0.16.0 logtail API byte-compatible; there is no second implementation.

// OverflowTemplate is logtemplate.OverflowTemplate.
const OverflowTemplate = logtemplate.OverflowTemplate

// OverflowTemplateID is logtemplate.OverflowTemplateID.
const OverflowTemplateID int64 = logtemplate.OverflowTemplateID

// AppendTemplate is logtemplate.AppendTemplate.
func AppendTemplate(dst []byte, msg string) []byte { return logtemplate.AppendTemplate(dst, msg) }

// TemplateID is logtemplate.TemplateID.
func TemplateID(template []byte) int64 { return logtemplate.TemplateID(template) }
