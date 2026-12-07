// Copyright 2022 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package cdc

import (
	"net/http"
	"net/http/pprof"

	"github.com/gin-gonic/gin"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tiflow/cdc/api/owner"
	"github.com/pingcap/tiflow/cdc/api/status"
	v1 "github.com/pingcap/tiflow/cdc/api/v1"
	v2 "github.com/pingcap/tiflow/cdc/api/v2"
	"github.com/pingcap/tiflow/cdc/capture"
	_ "github.com/pingcap/tiflow/docs/swagger" // use for OpenAPI online docs
	"github.com/pingcap/tiflow/pkg/config"
	"github.com/pingcap/tiflow/pkg/util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	swaggerFiles "github.com/swaggo/files"
	ginSwagger "github.com/swaggo/gin-swagger"
)

// RegisterRoutes create a router for OpenAPI
func RegisterRoutes(
	router *gin.Engine,
	capture capture.Capture,
	registry prometheus.Gatherer,
) {
	// online docs
	router.GET("/swagger/*any", ginSwagger.WrapHandler(swaggerFiles.Handler))

	// Open API V1
	v1.RegisterOpenAPIRoutes(router, v1.NewOpenAPI(capture))
	// Open API V2
	v2.RegisterOpenAPIV2Routes(router, v2.NewOpenAPIV2(capture))

	// Owner API
	owner.RegisterOwnerAPIRoutes(router, capture)

	// Status API
	status.RegisterStatusAPIRoutes(router, capture)

	// Log API
<<<<<<< HEAD
	router.POST("/admin/log", gin.WrapF(owner.HandleAdminLogLevel))
	router.GET("/config", func(c *gin.Context) {
		c.JSON(http.StatusOK, config.GetGlobalServerConfig())
=======
	authenticateMiddleware := middleware.AuthenticateMiddleware(capture)
	router.POST("/admin/log", middleware.ErrorHandleMiddleware(), authenticateMiddleware, gin.WrapF(owner.HandleAdminLogLevel))
	router.GET("/config", middleware.ErrorHandleMiddleware(), authenticateMiddleware, func(c *gin.Context) {
		c.JSON(http.StatusOK, redactServerConfig(config.GetGlobalServerConfig()))
>>>>>>> a7f23de6c1 (security(ticdc): harden API access and peer authentication (#13042))
	})

	// pprof debug API
	pprofGroup := router.Group("/debug/pprof/", middleware.ErrorHandleMiddleware(), authenticateMiddleware)
	pprofGroup.GET("", gin.WrapF(pprof.Index))
	pprofGroup.GET("/:any", gin.WrapF(pprof.Index))
	pprofGroup.GET("/cmdline", gin.WrapF(pprof.Cmdline))
	pprofGroup.GET("/profile", gin.WrapF(pprof.Profile))
	pprofGroup.GET("/symbol", gin.WrapF(pprof.Symbol))
	pprofGroup.GET("/trace", gin.WrapF(pprof.Trace))
	pprofGroup.GET("/threadcreate", gin.WrapF(pprof.Handler("threadcreate").ServeHTTP))

	// Failpoint API
	if util.FailpointBuild {
		// `http.StripPrefix` is needed because `failpoint.HttpHandler` assumes that it handles the prefix `/`.
		router.Any("/debug/fail/*any", middleware.ErrorHandleMiddleware(), authenticateMiddleware,
			gin.WrapH(http.StripPrefix("/debug/fail", &failpoint.HttpHandler{})))
	}

	// Promtheus metrics API
	prometheus.DefaultGatherer = registry
	router.Any("/metrics", gin.WrapH(promhttp.Handler()))
}
