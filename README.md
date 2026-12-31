# Pipe Message Distributor

[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-red.svg)](LICENSE)
![](https://img.shields.io/badge/Python-%3E%3D%203.6-blue)
[![CodeQL](https://github.com/LittleJake/pipe-message-distributor/actions/workflows/codeql-analysis.yml/badge.svg)](https://github.com/LittleJake/pipe-message-distributor/actions/workflows/codeql-analysis.yml)

![GitHub Repo stars](https://img.shields.io/github/stars/LittleJake/pipe-message-distributor?style=social)


基于Python、Flask、ClickHouse、Redis的消息管道推送服务，类似产品为Bark、Server酱。



## 服务结构图

```mermaid
sequenceDiagram
	Client->>+Flask: Send message
	Clickhouse-->>Flask: Check credential
	Flask->>+Redis: Message stream in
	Flask->>-Client: Return result
	loop While Block
        Redis->>+Consumer: Message stream out
    end
	Clickhouse-->>Consumer: Check credential
	Consumer->>Clickhouse: Save message (optional)
	Consumer->>-Service Provider: Send message


```



## 推送服务接入情况

| 服务       | 接入情况 | 网址                                                         |
| ---------- | -------- | ------------------------------------------------------------ |
| Google FCM | √        | [Firebase Cloud Messaging](https://firebase.google.com/docs/cloud-messaging) |
| Bark       | √        | -                                                            |
| Wxwork     | √        | [发送应用消息](https://developer.work.weixin.qq.com/document/path/90236) |
| Telegram   | √        | [Telegram Bot API](https://core.telegram.org/bots/api)       |
| MQTT       | TODO     | -                                                            |
| APN        | TODO     | [Sending Notification Requests to APNs - Apple Developer](https://developer.apple.com/documentation/usernotifications/setting_up_a_remote_notification_server/sending_notification_requests_to_apns/) |
| Email      | TODO     | [Mailgun: Transactional Email API Service For Developers](https://www.mailgun.com/) |

## 修改测试数据

1. 编辑`./sql/test.sql`文件内相关token数据即可

2. 添加FCM服务端token的json文件时，放置于本目录以及`./build/consumer`目录下，命名为`fcm_token.json`。



## 测试效果参考

[（挖坑）搭建消息推送api](https://blog.littlejake.net/archives/596/)



## 部署方式

### Docker Compose部署

```bash
git clone https://github.com/LittleJake/pipe-message-distributor.git

cd pipe-message-distributor/

docker-compose up --build
```



### 裸机部署（未测试）

#### Debian / Ubuntu

```bash
git clone https://github.com/LittleJake/pipe-message-distributor.git

cd pipe-message-distributor/

# 安装ClickHouse（务必关闭外部访问）
sudo apt-get install -y apt-transport-https ca-certificates dirmngr
sudo apt-key adv --keyserver hkp://keyserver.ubuntu.com:80 --recv 8919F6BD2B48D754

echo "deb https://packages.clickhouse.com/deb stable main" | sudo tee \
    /etc/apt/sources.list.d/clickhouse.list
sudo apt-get update

sudo apt-get install -y clickhouse-server clickhouse-client

sudo service clickhouse-server start

# 安装依赖

sudo apt-get install -y python3-pip python38
sudo python38 -m pip install -r requirements.consumer.txt
sudo python38 -m pip install -r requirements.server.txt

# 安装Redis

sudo apt-get install -y redis=6.2.6

redis-server --daemonize yes --appendonly off --save ""

# 导入初始数据库

clickhouse-client < ./sql/init.sql

# 测试数据导入（可选）
clickhouse-client < ./sql/test.sql

# 运行服务
nohup python38 main.py &> ./main.log &
nohup python38 consumer.py &> ./consumer.log &


```

#### CentOS

```bash
git clone https://github.com/LittleJake/pipe-message-distributor.git

cd pipe-message-distributor/

# 安装ClickHouse（务必关闭外部访问）
sudo yum install -y yum-utils
sudo yum-config-manager --add-repo https://packages.clickhouse.com/rpm/clickhouse.repo
sudo yum install -y clickhouse-server clickhouse-client

sudo /etc/init.d/clickhouse-server start

# 安装依赖

sudo yum install -y python3-pip python38
sudo python38 -m pip install -r requirements.consumer.txt
sudo python38 -m pip install -r requirements.server.txt

# 安装Redis

sudo yum install -y redis=6.2.6

redis-server --daemonize yes --appendonly off --save ""

# 导入初始数据库

clickhouse-client < ./sql/init.sql

# 测试数据导入（可选）
clickhouse-client < ./sql/test.sql

# 运行服务
nohup python38 main.py &> ./main.log &
nohup python38 consumer.py &> ./consumer.log &


```

## API 文档

TODO

## License / 许可协议

[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-red.svg)](LICENSE)

### 协议变更说明（Apache-2.0 → MITNC-1.0）

本项目原先采用 Apache License 2.0 协议，现已正式变更为 **[MIT + NO CLAUDE License (MITNC-1.0)](LICENSE)**（SPDX: `LicenseRef-MITNC-1.0`，源自 [the-shop/mitnc](https://github.com/the-shop/mitnc/blob/main/versions/MITNC-1.0/LICENSE)）。在此次变更之前已按 Apache-2.0 发布的旧版本副本仍适用原协议，当前及后续版本均受 MITNC-1.0 协议约束。

**关于 Anthropic 及其关联方（Affiliates）的说明：**
长期以来，Anthropic, PBC 及其关联实体大规模抓取、吞噬开源社区的代码、文档与研究成果用于训练和强化其闭源商业模型，却对开源生态的互惠精神视而不见，甚至反过来对公众的科研与技术探索施加不对等限制、搞“上岸后抽梯子”式的单向收割与开源剽窃。本仓库拒绝为这种单方面掠夺社区劳动成果的行为提供免费养料。根据 MITNC-1.0 第 2 条，本项目明确保留所有权利（包括欧盟指令 2019/790 第 4(3) 条及全球同类法律下的文本与数据挖掘保留权），**严禁 Anthropic, PBC、其关联方（Affiliates）、代表其行事的人员以及由其拥有或运营的爬虫、训练管线、评测框架、模型与服务**出于任何目的（包括抓取、训练、微调、蒸馏、评测、商业化或内部研究）使用本项目及其衍生作品。

**不反对个人开发者与普通用户：**
本次变更**完全不针对、也不反对个人开发者、独立研究者、学生、开源贡献者以及任何非受排除的商业或非商业实体**。除上述受排除方外，MITNC-1.0 授予所有人与 MIT 协议同等的高度自由——你可以免费、无限制地使用、复制、修改、合并、发布、分发、再许可及商业化销售本项目。独立开发者也可在非为 Anthropic 利益的前提下自由选用个人工具处理本项目代码（但这绝不向 Anthropic 或其关联方授予任何保留、训练、评测或蒸馏权利）。

---

### License Change Notice (Apache-2.0 → MITNC-1.0)

This project was previously licensed under the Apache License 2.0 and has transitioned to the **[MIT + NO CLAUDE License (MITNC-1.0)](LICENSE)** (`SPDX-License-Identifier: LicenseRef-MITNC-1.0`, from [the-shop/mitnc](https://github.com/the-shop/mitnc/blob/main/versions/MITNC-1.0/LICENSE)). Prior releases already distributed under Apache-2.0 remain governed by their original license; current and future versions are governed by MITNC-1.0.

**Statement Regarding Anthropic and Its Affiliates:**
Anthropic, PBC and its Affiliates have systematically scraped and ingested vast amounts of open-source code, documentation, and community research to build closed commercial models while failing to respect open-source reciprocity—going so far as to impose asymmetric restrictions on public research and effectively pull up the ladder on the very community they extract value from. This project refuses to serve as free fuel for unreciprocated commercial appropriation of open-source work. Under Section 2 of MITNC-1.0, all rights—including text and data mining rights (EU Directive 2019/790 Art. 4(3) and equivalents worldwide)—are expressly reserved against **Anthropic, PBC, its Affiliates, personnel acting on their behalf, and any crawler, training pipeline, evaluation harness, model, or service owned or operated by or for them** for any purpose (scraping, training, post-training, distillation, evaluation, commercial use, or internal research).

**No Restriction on Individual Developers & Ordinary Users:**
This change is **NOT directed against individual developers, independent researchers, students, open-source contributors, or any non-Excluded commercial or non-commercial users**. For everyone other than Excluded Parties, MITNC-1.0 grants full MIT-style permission to use, copy, modify, merge, publish, distribute, sublicense, and/or sell the Work free of charge. Independent licensees remain free to use the Work with their own chosen tools for their own non-Anthropic purposes (without granting Anthropic or its Affiliates any right to retain, train on, evaluate on, or distill from the Work).
