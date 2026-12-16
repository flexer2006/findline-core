package app

import (
	"slices"

	"go.uber.org/fx"
)

var BaseModules = fx.Options(
	PlatformModule,
	StorageModule,
	RouterModule,
	ServerModule,
)

func New(extraOpts ...fx.Option) *fx.App {
	return fx.New(slices.Concat([]fx.Option{BaseModules}, extraOpts)...)
}
