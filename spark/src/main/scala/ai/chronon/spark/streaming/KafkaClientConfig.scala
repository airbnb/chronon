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

package ai.chronon.spark.streaming

import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory

/**
  * Extra Kafka client properties for brokers that need TLS / mTLS (e.g. clusters with per-principal ACLs).
  *
  * Opt-in per topic: add `security.protocol=SSL` to the topic tokens, e.g.
  * `my.topic/host=kafka-x/port=19093/security.protocol=SSL`. Certificates are a property of the cluster the job runs
  * on, not of the GroupBy, so the `ssl.*` client settings come from Spark conf:
  * `spark.chronon.stream.kafka.ssl.keystore.location=/path` becomes `ssl.keystore.location=/path`.
  * Topics without the token get no extra properties, so existing jobs are unchanged.
  */
object KafkaClientConfig {
  @transient lazy val logger = LoggerFactory.getLogger(getClass)

  val SecurityProtocolToken = "security.protocol"
  val SslConfPrefix = "spark.chronon.stream.kafka.ssl."

  def resolve(topicParams: Map[String, String], sparkConf: Map[String, String]): Map[String, String] =
    topicParams.get(SecurityProtocolToken) match {
      case None => Map.empty
      case Some(protocol) =>
        val ssl =
          if (protocol.toUpperCase.contains("SSL")) {
            sparkConf.collect {
              case (key, value) if key.startsWith(SslConfPrefix) => s"ssl.${key.stripPrefix(SslConfPrefix)}" -> value
            }
          } else Map.empty[String, String]
        val props = ssl + (SecurityProtocolToken -> protocol)
        // keys only - values can include keystore passwords
        logger.info(s"Kafka client security properties: ${props.keys.toSeq.sorted.mkString(", ")}")
        props
    }

  def resolve(topicParams: Map[String, String], session: SparkSession): Map[String, String] =
    resolve(topicParams, session.conf.getAll)
}
