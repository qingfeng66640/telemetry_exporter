"""telemetry_exporter —— 核心遥测采集与导出插件。

⚠️ 本文件**不得** import 插件子模块。框架加载器以
``telemetry_exporter.plugin`` 为独立模块路径导入入口文件（见
``src/core/components/loader.py`` 的文件夹加载逻辑）；若此处 re-export，
会先以包身份执行 ``telemetry_exporter.__init__``，导致入口模块处于
「正在导入」状态而取不到 ``TelemetryExporterPlugin``，
真实加载报 ``cannot import name 'TelemetryExporterPlugin' from 'telemetry_exporter.plugin'``。

插件入口类请从 ``telemetry_exporter.plugin`` 导入。

设计约束与不合规引用登记见 :mod:`telemetry_exporter.compliance`。
"""

from __future__ import annotations
