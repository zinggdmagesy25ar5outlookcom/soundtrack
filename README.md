# 声轨 · 云端版

这是电脑版「声轨」的服务器版：同一套 Flask 程序 + 17 个音乐源 + 同一个网页界面，
部署到公网以后 iPhone / 任何手机、任何电脑打开网址就能用，**电脑关机也不影响**。

## 目录里有什么

| 文件 | 作用 |
| --- | --- |
| `app.py` | 主程序（已适配 Linux 与平台的 `$PORT`） |
| `soda_source.py` | 汽水音乐源 |
| `static/` | 网页界面（含 PWA 清单，iPhone 可添加到主屏幕） |
| `data/` | 收藏种子（运行后写入收藏、下载历史） |
| `requirements.txt` | 依赖：musicdl 2.14.2 + Flask + mutagen |
| `Dockerfile` | 一条命令就能跑起来的镜像定义 |
| `render.yaml` | Render 一键部署配置（新加坡节点、免费档） |

## 用 Render 部署（免费）

1. 注册 / 登录 [github.com](https://github.com)，新建一个 **Public** 仓库。
2. 把这个目录里的所有文件（不含本说明也行）拖进仓库网页上传，提交。
3. 注册 / 登录 [render.com](https://render.com)，选 **Sign in with GitHub**。
4. 点 **New → Web Service**，选中刚才的仓库；Render 读到 `render.yaml`/`Dockerfile` 会自动按 Docker 部署。
5. 等构建完成（首次约 5–8 分钟），拿到形如 `https://soundtrack-xxxx.onrender.com` 的网址。

## 用国内云（更稳，约 ¥25/月）

阿里云 / 腾讯云轻量应用服务器（1 核 2G 即可），装 Docker 后：

```bash
git clone <你的仓库> soundtrack && cd soundtrack
docker build -t soundtrack .
docker run -d --restart=always -p 80:8000 --name soundtrack \
  -e PORT=8000 -e MUSICDL_DOWNLOAD_DIR=/app/downloads soundtrack
```

然后在安全组放行 80 端口，用 `http://服务器IP/` 访问。境外节点（Render 等）
访问咪咕、网易云这类国内源可能被拒，国内服务器没有这个问题。

## 手机上怎么用

iPhone：Safari 打开网址 → 分享 → **添加到主屏幕**，之后像 App 一样点开。
安卓：Chrome 打开网址 → 菜单 → 添加到主屏幕；也可以用桌面的「声轨.apk」（本地版）。

## 已知限制

- Render 免费档 15 分钟没人访问会休眠，下一次打开要等 40–90 秒。
- 免费档磁盘是临时的：重新部署会清空已下载的歌和收藏。
- 云端版没有「桌面小组件」，那个功能只在 Windows 上跑。
- 下载按钮先把歌存到服务器，想真正存进手机就在下载历史里点「保存到手机」。
