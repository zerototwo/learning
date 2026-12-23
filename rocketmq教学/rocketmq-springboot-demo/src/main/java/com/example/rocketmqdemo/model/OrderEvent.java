package com.example.rocketmqdemo.model;

import java.math.BigDecimal;

/** 业务消息体:演示对象通过 JSON 收发 */
public record OrderEvent(String orderId, String userId, BigDecimal amount, String status) {
}
