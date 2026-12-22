package djoemo

import "context"

type LogInterface interface {
	WithContext(context.Context) LogInterface
	WithField(string, any) LogInterface
	WithFields(map[string]any) LogInterface
	Info(string)
	Warn(string)
	Error(string)
}

type nopLog struct{}

func NewNopLog() LogInterface                             { return nopLog{} }
func (l nopLog) WithContext(context.Context) LogInterface { return l }
func (l nopLog) WithField(string, any) LogInterface       { return l }
func (l nopLog) WithFields(map[string]any) LogInterface   { return l }
func (nopLog) Info(string)                                {}
func (nopLog) Warn(string)                                {}
func (nopLog) Error(string)                               {}
