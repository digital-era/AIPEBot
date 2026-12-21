#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
智源每周热点（生物医学） 自动化生成脚本 —— 最终版（全量修改）
每周日北京时间 9:30 自动执行：
1. 拉取 genhotBM.txt 提示词
2. 打开智谱清言 ChatGLM（chatglm.cn），开启联网搜索
3. 提交提示词并等待生成（基于 .enter-icon-container 状态机判断）
4. 提取 HTML 代码
5. 保存为 智源每周热点_YYYY-MM-DD.html
6. （可选）提交到 digital-era/TrendBM 仓库的 ht 目录
登录态说明：
- USE_EXISTING_CHROME = True（推荐）：连接已用 --remote-debugging-port=9222 启动的 Chrome，直接复用登录态
- USE_EXISTING_CHROME = False：使用 Playwright 独立 browser_data，需在该窗口登录一次
★ ChatGLM 实际 DOM 要点（全部已适配）：
  ① 发送/停止按钮状态机（.enter-icon-container）：
     空闲：    .enter-icon-container.empty        （钢笔图标）
     填入内容：.enter-icon-container               （empty 类消失）
     生成中：  .enter-icon-container:not(.empty)   （白色方块停止图标）
     生成结束：.enter-icon-container.empty        （钢笔图标回归）
  ② 输入框：textarea 带 scroll-display-none（视觉隐藏但真实存在），
     必须用 state="attached" 等待，点击可见容器 .input-box-inner 聚焦后注入
  ③ 新建对话按钮：侧边栏 div.new-session（圆圈+加号 SVG 图标）
"""
import asyncio
import re
import subprocess
import sys
import os
import glob
import shutil
from datetime import datetime, timedelta
from pathlib import Path
import pytz
import requests
from playwright.async_api import async_playwright, TimeoutError as PlaywrightTimeout
# ===================== 配置区 =====================
# ★ 提示词来源（如放在别处请修改）
PROMPT_URL = "https://raw.githubusercontent.com/digital-era/AIPEBot/main/hot/genhotBM.txt"
# ★ 目标大模型平台：智谱清言 ChatGLM
AI_PLATFORM_URL = "https://chatglm.cn/"
CHAT_PAGE_URL = "https://chatglm.cn/"
# 浏览器数据目录（仅 USE_EXISTING_CHROME=False 时使用）
BROWSER_DATA_DIR = Path("./browser_data")
# 生成结果保存目录
OUTPUT_DIR = Path("./outputbm")

MINLEN_HTML = 7000

def clean_output_dir():
    """运行前清空 output 目录下的所有文件（保留目录本身）。"""
    print(f"[0/6] 清空输出目录 {OUTPUT_DIR} ...")
    if not os.path.isdir(OUTPUT_DIR):
        os.makedirs(OUTPUT_DIR, exist_ok=True)
        print("      目录不存在，已创建 ✓")
        return
    removed = 0
    for f in glob.glob(os.path.join(OUTPUT_DIR, "*")):
        try:
            if os.path.isfile(f) or os.path.islink(f):
                os.remove(f)
                removed += 1
            elif os.path.isdir(f):
                shutil.rmtree(f)
                removed += 1
        except Exception as e:
            print(f"      ⚠️ 无法删除 {f}: {e}")
    print(f"      已清理 {removed} 个历史文件 ✓")
    
BEIJING_TZ = pytz.timezone("Asia/Shanghai")

def sanitize_html(html: str) -> str:
    """清除 iframe/srcdoc 渲染时被注入的标签，恢复可独立打开的源码形态。

    只处理 iframe 注入的三类已知物，模型源码中的内容一律不动：
      1. <base href="about:srcdoc">   → 页内锚点 #xxx 失效的元凶
      2. <html style="overflow:auto"> → iframe 容器注入
      3. <style>body{height:100%}</style> → iframe 撑高块
    """
    html = re.sub(r'<base\b[^>]*>\s*', '', html, flags=re.I)
    html = re.sub(r'(<html\b[^>]*?)\s+style\s*=\s*("[^"]*"|\'[^\']*\')',
                  r'\1', html, flags=re.I)
    html = re.sub(r'<style>\s*body\s*\{\s*height:\s*100%;?\s*\}\s*</style>',
                  '', html, flags=re.I)
    return html


# ★ 针对「智源每周热点 · 生物医学」定制的有效性校验
def validate_html(html: str) -> tuple[bool, list[str]]:
    """校验生成的 HTML 是否为有效产出。返回 (是否通过, 失败原因列表)。"""
    errors = []

    # ★ 日期基准：北京时间"今天"（统一 aware，全函数只用这一次定义）
    now_bj = datetime.now(BEIJING_TZ)
    yest = now_bj - timedelta(days=1)
    y2   = now_bj - timedelta(days=2)
    y3   = now_bj - timedelta(days=3)

    # ① 必须是完整 HTML
    if not html.lstrip().lower().startswith("<!doctype html"):
        errors.append("不是以 <!DOCTYPE html> 开头的完整 HTML")

    # ② 标题必须是「智源每周热点」生物医学页面
    if "智源每周热点" not in html[:6000]:
        errors.append("未检出「智源每周热点」标题特征（可能是模型报错或复读示例页）")

    # ③ 模型报错特征
    if "服务出现异常" in html or "请稍后重试" in html:
        errors.append("检出模型报错文案（服务异常/请稍后重试）")
    if re.search(r"示例|EXAMPLE|example\.com", html[:5000]):
        errors.append("头部检出示例页特征")

    # ④ 编报日期 = 今日北京时间（支持 2026.10.10 / 2026-10-10 / 20261010）
    today_full = now_bj.strftime("%Y.%m.%d")
    today_dash = now_bj.strftime("%Y-%m-%d")
    today_compact = now_bj.strftime("%Y%m%d")
    if (today_full not in html) and (today_dash not in html) and (today_compact not in html):
        errors.append(f"未找到今日编报日期 {today_full}")

    # ⑤ 时间窗口：7 日窗口内任意一天、任意格式，命中一次即通过
    #    多格式兼容：10.09 / 10.9 / 10-09 / 10月9日 / 10 月 9 日 / 10月09日
    window_hit = False
    for d in (yest, y2, y3,
              now_bj - timedelta(days=4), now_bj - timedelta(days=5),
              now_bj - timedelta(days=6), now_bj - timedelta(days=7)):
        mm, dd = d.month, d.day
        fmts = [
            f"{mm}.{dd:02d}", f"{mm}.{dd}",            # 10.09 / 10.9
            f"{mm:02d}.{dd:02d}",                       # 10.09（月补零）
            f"{mm}-{dd:02d}", f"{mm:02d}-{dd:02d}",     # 10-09
            f"{mm}月{dd}日", f"{mm} 月 {dd} 日",         # 10月9日 / 10 月 9 日
            f"{mm:02d}月{dd:02d}日",                    # 10月09日
        ]
        if any(f in html for f in fmts):
            window_hit = True
            break
    if not window_hit:
        errors.append("未找到最近 7 日窗口内任何格式的日期")

    # ⑥ 六大子领域必须齐全（AI 制药 / AI 医疗 兼容带空格与不带空格两种写法）
    for kw in ("中医", "西医", "多组学", "脑机接口"):
        if kw not in html:
            errors.append(f"缺少子领域关键词：{kw}")
    for pair in (("AI 制药", "AI制药"), ("AI 医疗", "AI医疗")):
        if (pair[0] not in html) and (pair[1] not in html):
            errors.append(f"缺少子领域关键词：{pair[0]}")

    # ⑦ 内容量
    if len(html) < MINLEN_HTML:
        errors.append(f"HTML 过短（{len(html)} 字符）")

    # ⑧ 关键结构
    for kw in ("<style", "<body", "</html>"):
        if kw not in html.lower():
            errors.append(f"缺少关键标签 {kw}")

    # ⑨ ★ 残留行号检查：净化失败的产物不允许通过校验
    _residual = count_residual_line_numbers(html)
    if _residual > 3:
        errors.append(f"检测到 {_residual} 行疑似残留行号（净化失败）")

    return (len(errors) == 0, errors)

# ★ 提交目标：digital-era/TrendBM 仓库的 hot 目录
ENABLE_GIT_PUSH = True
TREND_REPO_PATH = Path("E:/TrendBM")      # ★ 本地 TrendBM 克隆路径，按需修改
GIT_REPO_SUBDIR = "ht"                    # ★ 目录为ht
GIT_COMMIT_MSG_PREFIX = "add biomed weekly hot topics"
# 生成超时（秒）
GENERATION_TIMEOUT = 1200  # 20 分钟
# 认为「生成结束」的稳定时间：连续这么多秒抽到的 HTML 长度不再明显增加
STABLE_SECONDS = 45
# 无头模式（仅独立浏览器模式有效）
HEADLESS = False
# ---------- 登录复用开关 ----------
# True  = 连接已启动的 Chrome（推荐，无需重复登录）
# False = 使用 Playwright 独立配置目录
USE_EXISTING_CHROME = True
CDP_URL = "http://127.0.0.1:9222"
# 报错关键词（出现且无新 HTML 时判定失败）
ERROR_KEYWORDS = ["服务异常", "服务出现异常", "出现错误", "请求失败",
                  "请稍后重试", "请重试", "网络错误"]
                  
# ★★ 发送/停止按钮 —— 新版（2024 改版：send-button 两态状态机）+ 旧版（enter-icon-container）兼容 ★★
# 发送按钮（空闲态）：新版优先，旧版兜底
SEND_BTN_SELECTORS = [
    # —— 新版 ——
    'button[aria-label="发送"]',
    'button.send-button:not(.send-button--stop)',
    'button.send-button',
    # —— 旧版兜底 ——
    '.enter-icon-container:not(.empty)',
    '.enter-icon-container',
]

# 生成中（停止态）：新版优先，旧版兜底
STOP_BTN_SELECTORS = [
    # —— 新版 ——
    'button[aria-label="停止生成"]',
    'button.send-button--stop',
    # —— 旧版兜底（原逻辑：输入框区域内不带 empty 的容器 = 白色方块停止图标）——
    '.input-box-inner .enter-icon-container:not(.empty)',
    '[class*="input-box"] .enter-icon-container:not(.empty)',
]

# 旧版单常量仍保留引用（click_send 兜底用），避免其他地方报错
SEND_BTN_CONTAINER = ".enter-icon-container"

# ★★ ChatGLM 新建对话选择器（基于实际 DOM：class 为 new-session，圆圈+加号图标）
NEW_CHAT_SELECTORS = [
    # ★ 新版 DOM：侧边栏按钮，aria-label / data-tour 最稳定
    'button[aria-label="新对话"]',
    'button[data-tour="new-chat"]',
    'button.sidebar-nav__item:has(.sidebar-nav__label:text("新对话"))',
    # 旧版兜底保留
    'div.new-session',
    '.new-session:not(.new-session-collapse)',
    'div[class*="new-session"]',
    # ★ 修正 SVG 特征：真实图标 viewBox 是 24 24（圆圈+加号）
    '.el-tooltip__trigger:has(svg[viewBox="0 0 24 24"])',
    'button:has-text("新对话")',
    'text="新对话"',
]

# ==================================================
async def wait_for_new_chat_menu(page, timeout_ms: int = 15000) -> bool:
    """等待侧边栏「新对话」入口渲染出来（SPA 异步渲染）"""
    print("      等待侧边栏菜单渲染...")
    for sel in NEW_CHAT_SELECTORS:
        try:
            await page.wait_for_selector(sel, state="visible", timeout=timeout_ms)
            return True
        except Exception:
            continue
    print(f"      ⚠️ 等待 {timeout_ms // 1000} 秒仍未出现「新对话」入口")
    return False
def get_beijing_date() -> str:
    """返回今天北京时间日期 YYYY-MM-DD"""
    return datetime.now(BEIJING_TZ).strftime("%Y-%m-%d")
def fetch_prompt() -> str:
    """从 GitHub 拉取提示词"""
    print("[1/6] 正在拉取提示词...")
    resp = requests.get(PROMPT_URL, timeout=30)
    resp.raise_for_status()
    prompt = resp.text.strip()
    print(f"      提示词长度: {len(prompt)} 字符")
    return prompt
    
# ★★★ HTML 提取 —— 取最后一个匹配（模型输出在提示词之后），
#      支持截断的版本
def extract_last_html(text: str) -> tuple[str | None, bool]:
    """提取最后一个 HTML；若无闭合 </html> 则返回截断片段。
    返回 (html 或 None, 是否截断)"""
    starts = [m.start() for m in re.finditer(r'<!DOCTYPE\s+html', text, re.IGNORECASE)]
    if not starts:
        return None, False
    start = starts[-1]
    end = text.rfind('</html>')
    if end != -1 and end > start:
        return text[start:end + len('</html>')].strip(), False
    return text[start:].strip(), True   # ★ 截断也返回， salvage
    
    
# ---------- 新增：行内行号清理（DOM 序列化场景） ----------
# 行号夹在行中间的形态（候选来自 iframe outerHTML 序列化时出现）：
#   <!DOCTYPE html> 2 <html ...        （number 前是 >，后是 <）
#   </div> 145 <div class="kicker">    （同上）
#   ...} 9 --paper:#faf8f5;            （number 前是 } 或 {，后是 CSS 属性）
# 安全约束（防误删）：
#   - 前面必须是 > ; } { " ' 之一（标签/CSS/属性值边界）
#   - 后面必须是 <tag、--var、.class、:prop 之一（标签或 CSS 结构）
#   - 因此「500 万」「12 月」「3:2」这类正文数字不会命中
INLINE_LINENO_PAT = re.compile(
    # 前边界：标签闭合 / 注释尾 / CSS 花括号 / 引号 / 逗号 / 右括号
    r'(?<=[>;{}"\'/),])\s*\d{1,4}\s+'
    # 后边界：<tag、/*、*{、}、{、--var、.class、:prop、裸标识符
    r'(?=<[a-zA-Z/!]|/\*|\*|\}|\{|--[A-Za-z]|\.[A-Za-z_-]|:[A-Za-z_]|[A-Za-z])'
)


def _strip_inline_linenos(html: str) -> tuple[str, int]:
    """清除行内行号，返回 (清理后文本, 清除个数)。与行级规则互补。"""
    return INLINE_LINENO_PAT.subn("\n", html)
    
# ---------- 新增两个辅助函数（放在 strip_line_numbers 之前） ----------
def _is_struct_line(s: str) -> bool:
    """判断是否为 HTML 结构行（单个标签 / 闭合标签 / 注释）。
    收紧版：整行只允许一个标签，内部不允许出现文本（含 `>` 之外的字符）。
    """
    t = s.strip()
    if not t:
        return False
    if t.startswith("<!--") and t.endswith("-->"):
        return True
    # 单个标签：</?tag 属性?>，整行从头到尾仅一个标签
    return bool(re.fullmatch(r'</?[a-zA-Z][\w-]*(\s[^>]*)?>', t))


def _parse_pure_num_line(s: str):
    """若是 1~9999 的纯数字行，返回其值；否则返回 None。"""
    t = s.strip()
    if re.fullmatch(r'\d{1,4}', t):
        v = int(t)
        if 1 <= v <= 9999:
            return v
    return None


# ---------- 替换原 strip_line_numbers ----------
def strip_line_numbers(html: str) -> str:
    """
    清除模型输出时加的行号前缀。两种形态都覆盖：
    1) 行号 + 内容同行（原有规则）：
       - 无空格：紧贴字母 / '<' / '/'        → 删
       - 有空格：剩余内容非中文开头          → 删
    2) 行号独占一行（新增规则）：
       - 纯数字（1~9999，≤4 位）
       - 前一非空行是 HTML 结构行或另一行号
       - 且后一非空行是 HTML 结构行或另一行号
       → 整行删除
    中文开头的正文行（如「600 亿美元」独立成行）不会被误删。
    """
    lines = html.split("\n")
    n = len(lines)

    def prev_nonempty_idx(i):
        for j in range(i - 1, -1, -1):
            if lines[j].strip():
                return j
        return None

    def next_nonempty_idx(i):
        for j in range(i + 1, n):
            if lines[j].strip():
                return j
        return None

    def is_standalone_lineno(i: int) -> bool:
        if _parse_pure_num_line(lines[i]) is None:
            return False
        pi = prev_nonempty_idx(i)
        ni = next_nonempty_idx(i)
        prev_ok = next_ok = False
        if pi is not None:
            p = lines[pi].strip()
            prev_ok = _is_struct_line(p) or _parse_pure_num_line(p) is not None
        if ni is not None:
            q = lines[ni].strip()
            next_ok = _is_struct_line(q) or _parse_pure_num_line(q) is not None
        return prev_ok and next_ok

    drop = [is_standalone_lineno(i) for i in range(n)]

    out = []
    pat = re.compile(r'^(\s{0,8})(\d{1,4})(\s*)(.*)$')
    for i, line in enumerate(lines):
        if drop[i]:
            continue
        m = pat.match(line)
        if m:
            indent, num, gap, rest = m.groups()
            # strip_line_numbers 的 gap == "" 分支，替换为：
            if gap == "":
                # 原有：紧贴字母 / < / /
                if rest and re.match(r'^[A-Za-z</]', rest):
                    out.append(indent + rest)
                    continue
                # 新增：CSS 结构字符前缀（这次 11-17 的行号形态）
                if rest:
                    # 冒号：要求后面紧跟字母/下划线（排除 100:50 这类比分/时间）
                    if re.match(r'^:[A-Za-z_]', rest):
                        out.append(indent + rest); continue
                    # 点：要求后面紧跟字母/下划线/连字符（排除 100.5 这类小数）
                    if re.match(r'^\.[A-Za-z_-]', rest):
                        out.append(indent + rest); continue
                    # 其它 CSS/HTML 符号：* @ } ] [ ! >
                    if re.match(r'^[*@}\[\]!>]', rest):
                        out.append(indent + rest); continue
            else:
                rest_l = rest.lstrip()
                if rest_l == "" or not re.match(r'^[\u4e00-\u9fff]', rest_l):
                    out.append(indent + rest)
                    continue
                    
        out.append(line)
        result = "\n".join(out)
        # ★ 行内行号清理（DOM 序列化导致行号不在行首的场景）
        result, _n_inline = _strip_inline_linenos(result)
        
    return result


# ---------- 替换原 count_residual_line_numbers ----------
def count_residual_line_numbers(html: str) -> int:
    """统计疑似残留行号的行数（与 strip_line_numbers 同一判定规则）。"""
    lines = html.split("\n")
    n = len(lines)

    def prev_nonempty_idx(i):
        for j in range(i - 1, -1, -1):
            if lines[j].strip():
                return j
        return None

    def next_nonempty_idx(i):
        for j in range(i + 1, n):
            if lines[j].strip():
                return j
        return None

    pat = re.compile(r'^(\s{0,8})(\d{1,4})(\s*)(.*)$')
    cnt = 0
    for i, line in enumerate(lines):
        # 规则 2：纯数字行号
        if _parse_pure_num_line(line) is not None:
            pi = prev_nonempty_idx(i)
            ni = next_nonempty_idx(i)
            prev_ok = next_ok = False
            if pi is not None:
                p = lines[pi].strip()
                prev_ok = _is_struct_line(p) or _parse_pure_num_line(p) is not None
            if ni is not None:
                q = lines[ni].strip()
                next_ok = _is_struct_line(q) or _parse_pure_num_line(q) is not None
            if prev_ok and next_ok:
                cnt += 1
                continue
        # 规则 1：行号 + 内容同行
        m = pat.match(line)
        if not m:
            continue
        _, num, gap, rest = m.groups()
        if gap == "":
            if rest and re.match(r'^[A-Za-z</]', rest):
                cnt += 1
        else:
            rest_l = rest.lstrip()
            if rest_l == "" or not re.match(r'^[\u4e00-\u9fff]', rest_l):
                cnt += 1   
    
    # ★ 行内行号计数（与 _strip_inline_linenos 同一 pattern，保证判定一致）
    _, inline_cnt = _strip_inline_linenos(html)
    cnt += inline_cnt
    return cnt

async def is_logged_in(page) -> bool:
    """更稳健的登录判断：存在「登录」按钮则视为未登录"""
    # ★ chatglm.cn 未登录时通常显示「登录 / 注册」按钮
    for sel in ['button:has-text("登录")', 'a:has-text("登录")',
                ':text("登录 / 注册")', ':text("登录/注册")']:
        try:
            loc = page.locator(sel)
            if await loc.count() > 0 and await loc.first.is_visible(timeout=1500):
                return False
        except Exception:
            continue
    return True
async def verify_new_chat(page, baseline_before: int) -> bool:
    """
    ★ 修改：点击后验证确实进入了新会话。
    双重验证：① 页面文本明显变少；② 输入框空态占位符出现（新对话页特征）。
    """
    try:
        # 验证 1：页面文本明显变少
        body_len = len((await page.locator("body").text_content() or "").strip())
        text_ok = body_len < max(baseline_before * 0.7, baseline_before - 500)
        if text_ok:
            return True
        # 验证 2：输入框空态占位符出现（新对话页特征）
        placeholder = page.locator(".custom-placeholder", has_text="和我聊聊天吧")
        if await placeholder.count() > 0:
            return True
        return False
    except Exception:
        return True
async def start_new_chat(page) -> bool:
    """新建会话：多候选选择器点击 + URL 导航硬刷新 + Ctrl+K 快捷键 + 最终重试"""
    print("      尝试新建对话...")
    # --- 策略 1：等待菜单渲染后逐个候选选择器点击 ---
    menu_ready = await wait_for_new_chat_menu(page, timeout_ms=15000)
    if menu_ready:
        for sel in NEW_CHAT_SELECTORS:
            try:
                items = page.locator(sel)
                n = await items.count()
                if n == 0:
                    continue
                for i in range(n):
                    item = items.nth(i)
                    try:
                        if await item.is_visible():
                            before = len((await page.locator("body").text_content() or "").strip())
                            await item.click()
                            print(f"      已点击「新对话」（{sel} 第 {i + 1} 项）")
                            await page.wait_for_timeout(3000)
                            if await verify_new_chat(page, before):
                                print("      已进入新会话 ✓")
                                return True
                            print("      点击后未确认进入新会话，尝试下一候选...")
                            break
                    except Exception:
                        continue
            except Exception:
                continue
    # --- 策略 2：URL 直接导航到根路径（新对话页）+ 硬刷新 ---
    print("      菜单点击未成功，尝试 URL 导航到新对话页（含硬刷新）...")
    try:
        # ★ 强制去根路径，剥离 cid 参数
        clean_url = "https://chatglm.cn/"
        await page.goto(clean_url, wait_until="domcontentloaded", timeout=30000)
        await page.reload(wait_until="domcontentloaded")
        await page.wait_for_timeout(3000)
        ta = page.locator("textarea").first
        await ta.wait_for(state="attached", timeout=15000)
        # ★ 再确认 URL 没有被重定向回带 cid 的页面
        final_url = page.url or ""
        if "cid=" in final_url:
            print(f"      ⚠️ 重定向后仍带 cid（{final_url[:60]}...），再跳一次...")
            await page.goto(clean_url, wait_until="domcontentloaded", timeout=30000)
            await page.wait_for_timeout(2000)
        print("      已通过 URL 进入新对话页 ✓")
        return True
    except Exception as e:
        print(f"      ⚠️ URL 导航失败: {str(e).split(chr(10))[0][:80]}")

    # --- 策略 2.5：快捷键新建对话（Ctrl+K，覆盖菜单未渲染场景）---
    print("      尝试快捷键 Ctrl+K 新建对话...")
    try:
        await page.keyboard.press("Control+k")
        await page.wait_for_timeout(2500)
        ta2 = page.locator("textarea").first
        if await ta2.count() > 0:
            body_after = len((await page.locator("body").text_content() or "").strip())
            print(f"      快捷键已发送（页面文本长度 {body_after}，基线兜底仍有效）")
    except Exception:
        pass
    # --- 策略 3：最后再等一轮菜单重试点击 ---
    print("      最后重试：再等待菜单渲染后点击...")
    if await wait_for_new_chat_menu(page, timeout_ms=10000):
        try:
            await page.locator(NEW_CHAT_SELECTORS[0]).first.click()
            await page.wait_for_timeout(3000)
            print("      重试点击成功 ✓")
            return True
        except Exception:
            pass
    print("      ⚠️ 所有新建对话策略均失败，将依赖基线兜底")
    return False
    
# ★★★ 基于实际 DOM 的生成状态判断 新旧两版都识别 ★★★
async def is_generation_active(page) -> bool:
    """
    生成中判定 —— 新版三态 class 状态机（元素常驻，只读 class，不依赖可见性）：
      ① class 含 send-button--stop     → 生成中
      ② class 含 send-button--disabled → 已结束（生成结束后的空输入禁用态）
      ③ 纯 send-button（可发送态）      → 已结束
    旧版兜底：输入区作用域内非 empty 的 .enter-icon-container。
    ★ 连续检测失败不再永远返回 True，改为计数降级。
    """
    # 用函数属性记录连续失败次数（简单可靠）
    if not hasattr(is_generation_active, "_fail_streak"):
        is_generation_active._fail_streak = 0
    try:
        # —— 新版主信号：读 button.send-button 的 class（隐藏元素也能读）——
        btn = page.locator("button.send-button").first
        if await btn.count() > 0:
            cls = await btn.get_attribute("class") or ""
            is_generation_active._fail_streak = 0
            if "send-button--stop" in cls:
                return True                    # ① 生成中
            return False                       # ②③ --disabled / 可发送 = 已结束

        # —— 旧版兜底：输入区作用域内的非 empty 容器 ——
        scoped = page.locator(
            '.input-box-inner .enter-icon-container:not(.empty), '
            '[class*="input-box"] .enter-icon-container:not(.empty)'
        )
        if await scoped.count() > 0:
            is_generation_active._fail_streak = 0
            return await scoped.first.is_visible()

        # —— 两版都没命中 ——
        is_generation_active._fail_streak += 1
        # ★ 连续 6 次（约 30 秒）都两态皆无 → 状态机失效，交由直接观测判完成
        if is_generation_active._fail_streak >= 6:
            print(" ⚠️ 发送/停止按钮连续 30 秒均未检出，图标信号降级，依赖候选稳定性判定")
            return False
        return True
    except Exception:
        is_generation_active._fail_streak += 1
        if is_generation_active._fail_streak >= 6:
            return False
        return True

        
async def click_send(page) -> bool:
    """按候选顺序点击发送按钮（新版 → 旧版），失败则回车兜底。"""
    for sel in SEND_BTN_SELECTORS:
        try:
            btn = page.locator(sel).first
            if await btn.count() > 0 and await btn.is_visible(timeout=2000):
                await btn.click()
                print(f" 已点击发送按钮（{sel}）✓")
                await page.wait_for_timeout(1000)
                return True
        except Exception:
            continue
    # 回车兜底
    try:
        await page.keyboard.press("Enter")
        print(" 发送按钮点击失败，已按回车发送")
        return True
    except Exception:
        return False


async def detect_error_on_page(page) -> str | None:
    """若页面文本包含报错关键词则返回命中的关键词，否则 None"""
    try:
        body_text = await page.locator("body").text_content() or ""
        tail = body_text[-3000:]
        for kw in ERROR_KEYWORDS:
            if kw in tail:
                return kw
    except Exception:
        pass
    return None
    
async def generate_hot_page(prompt: str) -> str | None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    async with async_playwright() as p:
        context = None
        browser = None
        own_context = False
        if USE_EXISTING_CHROME:
            print("[2/6] 连接到已启动的 Chrome (CDP 9222)...")
            try:
                browser = await p.chromium.connect_over_cdp(CDP_URL)
            except Exception as e:
                print(f"❌ 无法连接 Chrome：{e}")
                print()
                print("请先用以下命令启动 Chrome，并在该窗口登录 https://chatglm.cn/ ：")
                print()
                print('  Windows:')
                print('    "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe" '
                      '--remote-debugging-port=9222 --user-data-dir="%TEMP%\\chrome-chatglm"')
                print()
                print("  macOS:")
                print("    /Applications/Google\\ Chrome.app/Contents/MacOS/Google\\ Chrome "
                      '--remote-debugging-port=9222 --user-data-dir="/tmp/chrome-chatglm"')
                print()
                print("  Linux:")
                print("    google-chrome --remote-debugging-port=9222 --user-data-dir=/tmp/chrome-chatglm")
                print()
                sys.exit(1)
            context = browser.contexts[0] if browser.contexts else await browser.new_context()
            page = None
            for pg in context.pages:
                if "chatglm.cn" in (pg.url or ""):
                    page = pg
                    break
            if page is None:
                page = context.pages[0] if context.pages else await context.new_page()
            own_context = False
        else:
            print("[2/6] 启动 Playwright 独立浏览器...")
            BROWSER_DATA_DIR.mkdir(parents=True, exist_ok=True)
            context = await p.chromium.launch_persistent_context(
                user_data_dir=str(BROWSER_DATA_DIR),
                headless=HEADLESS,
                viewport={"width": 1440, "height": 900},
                locale="zh-CN",
                channel="chrome",
                args=[
                    "--disable-blink-features=AutomationControlled",
                    "--no-sandbox",
                ],
            )
            page = context.pages[0] if context.pages else await context.new_page()
            own_context = True
        print("[3/6] 打开 ChatGLM 智谱清言...")
        # ★ v3 修复：登录后页面可能落在 alltoolsdetail?cid=xxx（历史会话/工具页），
        # 必须强制导航到根路径（新对话页），否则找不到联网开关/新建按钮、基线有旧内容
        if "chatglm.cn" not in (page.url or ""):
            await page.goto(AI_PLATFORM_URL, wait_until="domcontentloaded", timeout=60000)
        else:
            # 已在 chatglm 域内，检查是否落在带 cid 的会话/工具页
            url = page.url or ""
            if "alltoolsdetail" in url or "cid=" in url:
                print(f"      检测到落在会话/工具页（{url[:60]}...），强制跳转到新对话页...")
                await page.goto(AI_PLATFORM_URL, wait_until="domcontentloaded", timeout=30000)
            else:
                await page.reload(wait_until="domcontentloaded")
        await page.wait_for_timeout(2000)

        # 登录检测
        if not await is_logged_in(page):
            print("\n⚠️  检测到未登录！")
            if USE_EXISTING_CHROME:
                print("   请在已连接的 Chrome 窗口中手动登录（手机号/微信），")
            else:
                print("   请在打开的浏览器窗口中手动登录（手机号/微信），")
            print("   登录成功后回到终端按回车继续...\n")
            if (not USE_EXISTING_CHROME) and HEADLESS:
                print("无头模式下无法登录，请先将 HEADLESS = False 运行一次完成登录。")
                if own_context:
                    await context.close()
                sys.exit(1)
            input(">>> 登录完成后按回车继续 <<<")
            await page.reload(wait_until="domcontentloaded")
            await page.wait_for_timeout(2000)
            if not await is_logged_in(page):
                print("❌ 仍未检测到登录状态，退出。")
                if own_context:
                    await context.close()
                sys.exit(1)
        print("      已登录 ✓")
        # ★★★ 适配新版输入区（div.input-area > div.el-textarea > textarea.el-textarea__inner）：
        # textarea 本身可见，直接点击聚焦；旧版类名留作兜底，三重选择器任一命中即可
        textarea = page.locator(
            "textarea.el-textarea__inner, "        # 新版：Element Plus 标准类
            "textarea.scroll-display-none, "       # 旧版：隐藏式 textarea
            "textarea[placeholder]"                # 通用兜底
        ).first
        # ★ 聚焦目标：新版直接用 textarea 本身；旧版容器留兜底（任一命中）
        input_box = page.locator(
            "textarea.el-textarea__inner, "
            ".input-box-inner, "
            "div.el-textarea"                      # 新版外层容器（备用）
        ).first
        editable = page.locator("[contenteditable='true']").first   # 保留，无元素时自动跳过

        try:
            await textarea.wait_for(state="attached", timeout=15000)   # ★ attached 而非 visible
            print("      已找到输入区（textarea attached）✓")
        except PlaywrightTimeout:
            print("      ⚠️ 15秒未见输入区，尝试导航到对话页...")
            try:
                await page.goto(CHAT_PAGE_URL, wait_until="domcontentloaded", timeout=30000)
                await page.reload(wait_until="domcontentloaded")   # ★ 硬刷新
                await textarea.wait_for(state="attached", timeout=15000)
                print("      已通过 URL 进入对话页 ✓")
            except Exception:
                shot = OUTPUT_DIR / f"debug_no_textarea_{get_beijing_date()}.png"
                try:
                    await page.screenshot(path=str(shot), full_page=True)
                    print(f"      已保存截图: {shot}")
                except Exception:
                    pass
                raise RuntimeError(
                    "未找到对话输入区。可能原因：① 页面改版，"
                    "② 页面被引导弹窗遮挡，③ 登录态失效。请查看截图确认。"
                )
        # 新建对话，清掉上一次会话残留
        await start_new_chat(page)
        # ★ ChatGLM 联网搜索开关（页面上的「联网」按钮；找不到则提示）
        print("[4/6] 开启联网搜索...")
        online_btn = page.locator(
            'button:has-text("联网"), [class*="web-search"], '
            '[class*="online"], [data-tool-key="online"], '
            'span:has-text("联网")'
        )
        try:
            await online_btn.first.wait_for(state="visible", timeout=8000)
            if await online_btn.count() > 0:
                # 简单策略：点击一次（chatglm 联网开关有高亮态，重复点击无害性有限）
                try:
                    await online_btn.first.click()
                    await page.wait_for_timeout(800)
                    print("      已点击联网搜索开关 ✓")
                except Exception:
                    print("      ⚠️ 联网开关点击失败，请确认页面已开启联网搜索")
            else:
                print("      未找到联网开关，请确认已手动开启")
        except PlaywrightTimeout:
            print("      ⚠️ 未找到联网搜索开关，请确认页面上已开启「联网」")
        # 基线（双保险）：新建对话后正常应为 None
        try:
            body_before = await page.locator("body").text_content() or ""
        except Exception:
            body_before = ""
        baseline_html, _ = extract_last_html(body_before)
        if baseline_html:
            print(f"      [基线] 页面仍有旧 HTML（长度 {len(baseline_html)}），提取时将排除")
        else:
            print("      [基线] 当前会话干净，无旧 HTML ✓")
        # ★★★ 修复：填入提示词（textarea 不可见 → 点击可见容器聚焦 + insert_text 注入）
        print("[5/6] 填入提示词并发送...")
        filled = False
        try:
            # 点击可见容器触发聚焦（textarea 本身 click 会因不可见失败）
            try:
                await input_box.click(timeout=5000)
            except Exception:
                await page.locator(".custom-placeholder").first.click(timeout=5000)
            await page.wait_for_timeout(300)
            await page.keyboard.insert_text(prompt)   # ★ 瞬间注入，触发 input 事件
            filled = True
            print("      已聚焦输入框并注入提示词 ✓")
        except Exception as e:
            print(f"      点击聚焦失败（{str(e)[:60]}），尝试 JS 直接赋值...")
        if not filled:
            # ★ 终极兜底：JS 赋值 + 派发 input 事件（Vue 响应式可捕获）
            try:
                ok = await page.evaluate(
                    """(text) => {
                        const ta = document.querySelector('textarea');
                        if (!ta) return false;
                        ta.focus();
                        const setter = Object.getOwnPropertyDescriptor(
                            HTMLTextAreaElement.prototype, 'value').set;
                        setter.call(ta, text);
                        ta.dispatchEvent(new Event('input', { bubbles: true }));
                        ta.dispatchEvent(new Event('change', { bubbles: true }));
                        return true;
                    }""",
                    prompt,
                )
                if not ok:
                    shot = OUTPUT_DIR / f"debug_input_fail_{get_beijing_date()}.png"
                    await page.screenshot(path=str(shot), full_page=True)
                    raise RuntimeError(f"所有输入方式均失败，已保存截图 {shot}")
                print("      已通过 JS 赋值 + input 事件填入 ✓")
            except RuntimeError:
                raise
            except Exception as e:
                shot = OUTPUT_DIR / f"debug_input_fail_{get_beijing_date()}.png"
                try:
                    await page.screenshot(path=str(shot), full_page=True)
                except Exception:
                    pass
                raise RuntimeError(f"JS 赋值失败，已保存截图 {shot}: {e}")
        await page.wait_for_timeout(1500)   # ★ 等发送按钮从 empty 切换
        # 验证填入是否成功（发送激活检测（填词后验证，双版兼容））
        # 验证填入是否成功（发送激活检测，双版兼容）
        btn_active = page.locator(
            'button[aria-label="发送"]:not([disabled])'
            ':not(.send-button--disabled), '
            '.enter-icon-container:not(.empty)'
        )

        if await btn_active.count() > 0:
            print(" 发送按钮已激活 ✓")
        else:
            print(" ⚠️ 发送按钮未激活，尝试直接发送...")

        # ★★★ 无论激活与否，都执行发送（激活/未激活只是提示，发送才是动作）
        sent = await click_send(page)
        if not sent:
            raise RuntimeError("发送失败：所有发送方式均无效，请检查页面状态")
        await page.wait_for_timeout(2000)
        # ★ 发送后验证：应出现「停止生成」按钮或消息气泡开始出现
        try:
            await page.wait_for_selector(
                'button[aria-label="停止生成"], button.send-button--stop',
                timeout=10000,
            )
            print(" 已确认开始生成（出现停止按钮）✓")
        except Exception:
            print(" ⚠️ 10 秒内未检测到生成中状态，请人工确认是否已发送")


        
        # ★ 新增：从页面收集 HTML 候选
        # 渠道：① 各 iframe（画布/预览面板，真实产出所在）② 代码块 ③ body
        async def collect_html_candidate():
            best, best_trunc = None, False

            # ⓪ 尝试点开画布的「代码」视图（确保代码文本渲染）
            try:
                code_tab = page.locator('button:has-text("代码"), [role="tab"]:has-text("代码")')
                if await code_tab.count() > 0 and await code_tab.first.is_visible(timeout=1000):
                    await code_tab.first.click()
                    await page.wait_for_timeout(500)
            except Exception:
                pass

            # ① ★ 首要渠道：遍历所有 frame（画布预览面板是独立 iframe，
            #    生成的完整 HTML 文档就在其中，且不会混入提示词示例页）
            for frame in page.frames:
                try:
                    content = await frame.evaluate(
                        "() => document.documentElement.outerHTML")
                except Exception:
                    continue
                if not content or len(content) < 800:
                    continue
                # 画布里的文档可能以 <html> 开头（无 DOCTYPE），补齐便于校验
                h, tr = extract_last_html(content)
                if not h:
                    c = content.strip()
                    if c.lower().startswith("<html") and "智源每周热点" in c[:8000]:
                        h, tr = "<!DOCTYPE html>\n" + c, False
                if h and len(h) > 800:
                    h = strip_line_numbers(h)
                    if best is None or len(h) >= len(best):
                        best, best_trunc = h, tr

            # ② 聊天区代码块（旧版直出代码的场景仍保留）
            blocks = page.locator("pre, code, .markdown-body, [class*='markdown']")
            n = await blocks.count()
            for i in range(n):
                try:
                    t = await blocks.nth(i).text_content() or ""
                except Exception:
                    continue
                h, tr = extract_last_html(t)
                if h and len(h) > 800:
                    h = strip_line_numbers(h)
                    if best is None or len(h) >= len(best):
                        best, best_trunc = h, tr

            # ③ body 兜底
            try:
                body = await page.locator("body").text_content() or ""
            except Exception:
                body = ""
            h, tr = extract_last_html(body)
            if h and len(h) > 800:
                h = strip_line_numbers(h)
                if best is None or len(h) >= len(best):
                    best, best_trunc = h, tr

            return best, best_trunc

        print(f"      已发送，进入「等待+提取」合并循环（最长 {GENERATION_TIMEOUT} 秒）...")
        html_code = None
        last_truncated = False
        last_change = asyncio.get_event_loop().time()
        start_time = asyncio.get_event_loop().time()
        error_seen = None
        diag = 0

        def is_baseline(cand: str) -> bool:
            """候选是否就是提示词里的示例页（与基线相同/前缀高度一致）"""
            if not baseline_html:
                return False
            if abs(len(cand) - len(baseline_html)) < 300 and cand[:300] == baseline_html[:300]:
                return True
            if cand[:120] == baseline_html[:120]:
                return True
            return False
        
        last_printed = 0
        while asyncio.get_event_loop().time() - start_time < GENERATION_TIMEOUT:
            await page.wait_for_timeout(5000)
            waited = int(asyncio.get_event_loop().time() - start_time)

            active = await is_generation_active(page)   # ★ 图标状态：主信号

            cand, trunc = await collect_html_candidate()

            # ★ 排除基线（提示词示例页），只认模型真正输出
            if cand and is_baseline(cand):
                cand, trunc = None, False

            if cand and len(cand) > 800:
                if html_code is None or len(cand) > len(html_code) + 50:
                    html_code = cand
                    last_truncated = trunc
                    last_change = asyncio.get_event_loop().time()
                    print(f"      候选 HTML 更新：长度 {len(cand)}{'（截断）' if trunc else ''}"
                          f"{'｜仍在生成' if active else '｜已停止生成'}")
                if diag < 2:
                    print(f"      [诊断] 候选长度 {len(cand)}，截断={trunc}，图标active={active}")
                    diag += 1

            stable_for = asyncio.get_event_loop().time() - last_change

            # ★ 完成条件（主）：图标已结束 + 有排除基线后的候选 + 该候选已稳定
            if (not active) and html_code and stable_for >= 20:
                status = "完整" if not last_truncated else "截断"
                print(f"      ✅ 图标已停止生成，候选（{status}，长度 {len(html_code)}）稳定 20 秒，判定完成")
                break 
            
            # ★ 完成条件（次）：图标已结束很久但一直没拿到新候选 → 视为无有效输出
            if (not active) and html_code is None and \
                    (asyncio.get_event_loop().time() - start_time) > 120:
                print("      ⚠️ 图标已停止但未捕获到任何新 HTML 候选")
                # 继续轮询到超时，交给超时兜底处理

            err = await detect_error_on_page(page)
            if err and err != error_seen:
                error_seen = err
                print(f"      ⚠️ 检测到页面报错提示：「{err}」")

            # ★ 里程碑式打印：每跨过 30 秒整数刻度必打一条，不会漏
            if waited - last_printed >= 30:
                last_printed = (waited // 30) * 30
                print(f"      已等待 {last_printed} 秒...{'（生成中）' if active else '（已停止）'}")

        # 超时兜底
        if not html_code:
            if error_seen:
                if own_context:
                    await context.close()
                raise RuntimeError(
                    f"模型返回异常（「{error_seen}」），未生成新内容。请重试。"
                )
            screenshot_path = OUTPUT_DIR / f"debug_{get_beijing_date()}.png"
            await page.screenshot(path=str(screenshot_path), full_page=True)
            try:
                body_text = await page.locator("body").text_content() or ""
                diag_txt = OUTPUT_DIR / f"debug_{get_beijing_date()}.txt"
                diag_txt.write_text(body_text[:200000], encoding="utf-8")
                print(f"      已保存页面文本: {diag_txt}")
            except Exception:
                pass
            print(f"❌ 未能提取到完整 HTML，已保存截图: {screenshot_path}")
            if own_context:
                await context.close()
            raise RuntimeError("生成超时或未能提取 HTML")

        if not isinstance(html_code, str) or len(html_code) < 500:
            if own_context:
                await context.close()
            raise RuntimeError(f"提取结果无效: type={type(html_code)}, 预览={repr(html_code)[:100]}")
        # 行号残留检测：残留超过 3 行视为清洗失败，重新清洗一遍
        residual = count_residual_line_numbers(html_code)
        if residual > 3:
            print(f"      ⚠️ 检测到 {residual} 行疑似残留行号，执行二次清洗...")
            html_code = strip_line_numbers(html_code)
            residual2 = count_residual_line_numbers(html_code)
            print(f"      二次清洗后残留: {residual2} 行")
        print(f"      成功提取 HTML，长度: {len(html_code)} 字符")
        
        # ===== 等待+提取合并循环结束 =====

        # ★ 净化：剥离 iframe/沙箱注入物（base 标签、注入 script 等）
        if html_code:
            _before = len(html_code)
            html_code = sanitize_html(html_code)
            print(f" 已净化 HTML：{_before} → {len(html_code)} 字符")

        # ★★ 强制清洗 + 残留检测（最终产物最后一道防线，确保行号绝不残留）
        if html_code:
            # ★ 定位打印开始：定位诊断探针（定位后删除）----
            print(" [诊断] 清洗前头部 120 字符:")
            print("   ", repr(html_code[:120]))
            _probe, _probe_n = _strip_inline_linenos(html_code)
            print(f" [诊断] 行内模式直接命中 {_probe_n} 处")
            print(f" [诊断] strip_line_numbers 定义于第 "
                  f"{strip_line_numbers.__code__.co_firstlineno} 行")
            # ★ 定位打印结束：定位诊断探针（定位后删除）----      
            _before = len(html_code)
            html_code = strip_line_numbers(html_code)          # ① 强制清洗
            residual = count_residual_line_numbers(html_code)  # ② 残留检测
            print(f" 强制行号清洗：{_before} → {len(html_code)} 字符，残留行号 {residual} 行")
            if residual > 3:
                print(f" ⚠️ 残留 {residual} 行，执行二次清洗...")
                html_code = strip_line_numbers(html_code)
                residual2 = count_residual_line_numbers(html_code)
                print(f" 二次清洗后残留: {residual2} 行")
                if residual2 > 3:
                    print(" ❌ 二次清洗后仍残留行号，将交由校验拦截（另存 debug）")

        # 有效性校验
        ok, reasons = validate_html(html_code)

        if not ok:
            print("      ❌ HTML 校验失败：")
            for r in reasons:
                print(f"         - {r}")
            debug_path = OUTPUT_DIR / f"debug_invalid_{get_beijing_date()}.html"
            debug_path.write_text(html_code, encoding="utf-8")
            print(f"      无效 HTML 已另存: {debug_path}")
            if own_context:
                await context.close()
            return None
        print("      HTML 校验通过 ✓")
        if own_context:
            await context.close()
        return html_code
        
        
def save_and_optional_push(html_code: str, date_str: str) -> Path:
    """保存文件，可选提交到 GitHub（TrendBM / hot 目录）"""
    if not html_code or not isinstance(html_code, str):
        raise TypeError(f"html_code 无效，无法保存: type={type(html_code)}")
    # ★ 文件名：智源每周热点_YYYY-MM-DD.html
    filename = f"智源每周热点_{date_str}.html"
    output_path = OUTPUT_DIR / filename
    output_path.write_text(html_code, encoding="utf-8")
    print(f"[6/6] 已保存: {output_path}")
    if ENABLE_GIT_PUSH:
        if not TREND_REPO_PATH.exists():
            print(f"⚠️  未找到本地仓库 {TREND_REPO_PATH}，跳过 git 提交")
            return output_path
        # ★ 目录为 hot
        hot_dir = TREND_REPO_PATH / GIT_REPO_SUBDIR
        hot_dir.mkdir(parents=True, exist_ok=True)
        target = hot_dir / filename
        target.write_text(html_code, encoding="utf-8")
        try:
            GIT_USER_NAME = "digital-era"
            GIT_USER_EMAIL = "digital_era@sina.com"
            pull = subprocess.run(
                [
                    "git",
                    "-c", f"user.name={GIT_USER_NAME}",
                    "-c", f"user.email={GIT_USER_EMAIL}",
                    "-C", str(TREND_REPO_PATH),
                    "pull", "--rebase", "--autostash", "origin", "main",
                ],
                capture_output=True, text=True,
            )
            if pull.returncode != 0:
                err_msg = (pull.stdout or "") + (pull.stderr or "")
                print(f"      ⚠️ pull --rebase 失败: {err_msg}")
                subprocess.run(
                    ["git", "-C", str(TREND_REPO_PATH), "rebase", "--abort"],
                    capture_output=True,
                )
                subprocess.run(
                    ["git", "-C", str(TREND_REPO_PATH), "stash", "pop"],
                    capture_output=True,
                )
                print("      已中止 rebase，放弃本次推送（本地文件未受影响）")
                return output_path
            print("      已同步远端更新（pull --rebase --autostash）")
            subprocess.run(
                ["git", "-C", str(TREND_REPO_PATH), "add", f"{GIT_REPO_SUBDIR}/{filename}"],
                check=True,
            )
            subprocess.run(
                [
                    "git",
                    "-c", f"user.name={GIT_USER_NAME}",
                    "-c", f"user.email={GIT_USER_EMAIL}",
                    "-C", str(TREND_REPO_PATH),
                    "commit",
                    "-m",
                    f"{GIT_COMMIT_MSG_PREFIX} {filename}",
                ],
                check=True,
            )
            subprocess.run(
                ["git", "-C", str(TREND_REPO_PATH), "push"],
                check=True,
            )
            print(f"      已推送到 digital-era/TrendBM/{GIT_REPO_SUBDIR}/{filename}")
        except subprocess.CalledProcessError as e:
            print(f"⚠️  Git 操作失败: {e}")
    return output_path
async def main():
    date_str = get_beijing_date()
    print(f"===== 开始生成 智源每周热点（生物医学） ({date_str}) =====\n")
    clean_output_dir()
    prompt = fetch_prompt()
    html_code = await generate_hot_page(prompt)
    if not html_code:
        print("❌ 本次生成无效，任务判定为失败")
        sys.exit(2)
    save_and_optional_push(html_code, date_str)
    print("\n✅ 全部完成！")
if __name__ == "__main__":
    asyncio.run(main())
