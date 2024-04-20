package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/runtime"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	genericapiserver "k8s.io/apiserver/pkg/server"
	cliflag "k8s.io/component-base/cli/flag"
	logsapi "k8s.io/component-base/logs/api/v1"
	"k8s.io/component-base/version/verflag"
	edgev1 "xiaoshiai.cn/edge/pkg/apis/edge.xiaoshiai.cn/v1"
	"xiaoshiai.cn/edge/pkg/apiserver"
)

func GetScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	edgev1.AddToScheme(scheme)
	return scheme
}

func main() {
	if err := NewServerCmd().Execute(); err != nil {
		fmt.Println(err.Error())
		os.Exit(127)
	}
}

func NewServerCmd() *cobra.Command {
	options := apiserver.NewDefaultOptions()
	cmd := &cobra.Command{
		Use: "hub",
		RunE: func(cmd *cobra.Command, args []string) error {
			verflag.PrintAndExitIfRequested()
			// Activate logging as soon as possible, after that
			// show flags with the final logging configuration.
			if err := logsapi.ValidateAndApply(options.Logs, nil); err != nil {
				return err
			}
			cliflag.PrintFlags(cmd.Flags())
			if errs := options.Validate(); len(errs) != 0 {
				return utilerrors.NewAggregate(errs)
			}
			ctx := genericapiserver.SetupSignalContext()
			return apiserver.Run(ctx, options)
		},
	}
	fs := cmd.Flags()
	verflag.AddFlags(fs)
	options.AddFlags(fs)
	return cmd
}
