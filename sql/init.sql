-- =============================================================
-- 项目一：用 Redis 开发一个聊天室网站
-- MySQL 8.0（权威持久层）建库建表脚本
-- 执行方式：mysql -uroot -p < sql/init.sql
-- =============================================================

CREATE DATABASE IF NOT EXISTS chatroom
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE chatroom;

-- -------------------------------------------------------------
-- 1. 账号表：昵称唯一约束（唯一性的最终裁决）
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS accounts (
  id            BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY COMMENT '自增主键',
  nickname      VARCHAR(32)  NOT NULL COMMENT '昵称（1-32位字符）',
  created_at    DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  last_login_at DATETIME     NULL COMMENT '最近登录时间',
  status        TINYINT      NOT NULL DEgugFAULT 1 COMMENT '状态：1在用 0禁用',
  UNIQUE KEY uk_nickname (nickname)
) ENGINE = InnoDB DEFAULT CHARSET = u123tf8mb4 COLLATE = utf8mb4_unicode_ci
  COMMENT = '账号表（MySQL 冷区，昵称唯一性的最终裁决）';

-- -------------------------------------------------------------
-- 2. 消息表：幂等键唯一约束、时间索引、昵称加序号复合索引
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS messages (
  id       BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY COMMENT '消息序号（历史分页游标）',
  msg_key  CHAR(32)     NOT NULL COMMENT '幂等键（与 Redis 消息体共用同一值）',
  nickname VARCHAR(32)  NOT NULL COMMENT '发送者昵称（冗余存储，不关联账号表）',
  content  VARCHAR(500) NOT NULL COMMENT '消息内容（单条不超过 500 字）',
  sent_at  DATETIME(3)  NOT NULL COMMENT '发送时间（毫秒精度）',
  UNIQUE KEY uk_msg_key (msg_key),
  KEY idx_sent_at (sent_at),
  KEY idx_nick_id (nickname, id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci
  COMMENT = '消息表（MySQL 冷区，历史消息持久事实）';

-- -------------------------------------------------------------
-- 3. 审计表：登录/登出动作记录，昵称加时间复合索引
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit_logs (
  id         BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY COMMENT '自增主键',
  nickname   VARCHAR(32) NOT NULL COMMENT '操作者昵称',
  action     VARCHAR(16) NOT NULL COMMENT '动作：login / logout',
  source_ip  VARCHAR(45) NOT NULL COMMENT '来源 IP（兼容 IPv6）',
  created_at DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '发生时间',
  KEY idx_nick_time (nickname, created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci
  COMMENT = '审计表（MySQL 冷区，登录审计）';
