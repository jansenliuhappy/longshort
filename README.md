# NDX-Perp 美股合约全账户多空人数比监控（前后端一体 · 0 成本 GitHub Pages 版）

本项目将**前端可视化监控看板**与 **Binance（主）+ OKX（辅）自动采集告警脚本**整合在一个 GitHub 仓库中。部署后，GitHub Actions 每 30 分钟自动抓取真实行情（30M / 4H 双周期）、发送飞书/企微/邮件告警，并自动把最新真实数据发布到 **GitHub Pages**，打开网址即可随时查看真实盘面。

## 4 步零成本上线指南

1. **创建仓库并推送代码**
   - 在 GitHub 新建一个仓库（公开仓库免费支持 GitHub Pages；若为 Pro 账号也可使用私有仓库），将本压缩包内全部文件推送到 `main` 分支。
2. **开启 GitHub Pages（重要）**
   - 进入仓库 `Settings -> Pages -> Build and deployment -> Source`，选择 **`GitHub Actions`**。
3. **配置告警推送 Secrets（按需填写）**
   - 进入仓库 `Settings -> Secrets and variables -> Actions -> New repository secret`，添加：
     - `FEISHU_WEBHOOK`：飞书自定义机器人 Webhook
     - `WECOM_WEBHOOK`：企业微信群机器人 Webhook（可选）
     - `SMTP_HOST` / `SMTP_PORT`（如 `465`）/ `SMTP_USER` / `SMTP_PASS` / `EMAIL_TO`：邮件告警与盘前早报配置
4. **手动触发首次抓取与发布**
   - 进入仓库 `Actions` 页面，选择 `NDX-Perp Monitor & Deploy GitHub Pages`，点击 **`Run workflow`**。
   - 等待约 1 分钟运行完成后，访问 `https://<你的用户名>.github.io/<仓库名>/` 即可看到实时更新的真实多空人数比看板！

## 核心机制
- **自动发现美股合约（无合约不加入）**：内置包含 `ANT`（Anthropic）在内的 71 只纳斯达克 100 与美股前 100 候选母表，每次运行自动与 Binance `TRADIFI_PERPETUAL` 和 OKX `instCategory=3` 取交集，交易所上线新合约时自动纳管。
- **纯全账户多空人数比口径**：只统计所有持仓账户做多人数 ÷ 做空人数，不掺杂大户持仓比。
- **自动防刷屏**：告警冷却记录保存在 `data/alert_state.json`，默认同标的同级别 2 小时内不重复推送，美股周末休市自动静默。


## 免费额度提示
- **公开仓库（Public）**：GitHub Actions 免费不限量，每 15 分钟运行一次完全 0 成本（注意不要把 Webhook/密码明文写进代码，全部存放在 Secrets 中即可保证安全）。
- **私有仓库（Private）**：GitHub 免费账号每月提供 2,000 分钟 Actions 额度；当前默认每 30 分钟运行一次（`*/30 * * * *`），每月约消耗 1,200–1,450 分钟，稳稳控制在私有仓库免费 2,000 分钟额度内。
