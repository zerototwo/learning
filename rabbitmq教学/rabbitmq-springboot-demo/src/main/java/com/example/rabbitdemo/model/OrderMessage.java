package com.example.rabbitdemo.model;

import java.math.BigDecimal;

/** 业务消息体:演示对象通过 JSON 转换器收发 */
public record OrderMessage(String orderId, String userId, BigDecimal amount, String remark) {
}
