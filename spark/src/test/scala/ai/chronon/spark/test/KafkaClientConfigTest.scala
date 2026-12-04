/*
 *    Copyright (C) 2026 The Chronon Authors.
 *
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

package ai.chronon.spark.test

import ai.chronon.online.TopicInfo
import ai.chronon.spark.streaming.KafkaClientConfig
import org.junit.Assert._
import org.junit.Test

class KafkaClientConfigTest {

  private val sslConf = Map(
    "spark.chronon.stream.kafka.ssl.keystore.type" -> "PEM",
    "spark.chronon.stream.kafka.ssl.keystore.location" -> "/certs/client.pem",
    "spark.chronon.stream.kafka.ssl.truststore.location" -> "/certs/ca.pem",
    "spark.chronon.stream.max_retries" -> "5"
  )

  @Test
  def noTokenMeansNoExtraProperties(): Unit = {
    val params = TopicInfo.parse("kafka://my.topic/host=kafka-x/port=19092").params
    assertEquals(Map.empty[String, String], KafkaClientConfig.resolve(params, sslConf))
  }

  @Test
  def sslTokenPullsSslSettingsFromSparkConf(): Unit = {
    val params = TopicInfo.parse("kafka://my.topic/host=kafka-x/port=19093/security.protocol=SSL").params
    val expected = Map(
      "security.protocol" -> "SSL",
      "ssl.keystore.type" -> "PEM",
      "ssl.keystore.location" -> "/certs/client.pem",
      "ssl.truststore.location" -> "/certs/ca.pem"
    )
    assertEquals(expected, KafkaClientConfig.resolve(params, sslConf))
  }

  @Test
  def nonSslProtocolIgnoresSslSettings(): Unit = {
    val params = TopicInfo.parse("my.topic/host=kafka-x/port=9092/security.protocol=PLAINTEXT").params
    assertEquals(Map("security.protocol" -> "PLAINTEXT"), KafkaClientConfig.resolve(params, sslConf))
  }
}
