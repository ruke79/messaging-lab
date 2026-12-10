/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package txlab

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ConfigTest {

    @Test
    fun `no mechanism yields no properties at all`() {
        // The default demo broker is plaintext. A client that set SASL properties anyway
        // would fail to connect to it, so absence has to stay absence.
        assertEquals(emptyMap(), Config.saslProperties("", "u", "p"))
        assertEquals(emptyMap(), Config.saslProperties("   ", "u", "p"))
    }

    @Test
    fun `plain mechanism selects the plain login module`() {
        val props = Config.saslProperties("PLAIN", "checkout", "checkout-secret")
        assertEquals("SASL_PLAINTEXT", props["security.protocol"])
        assertEquals("PLAIN", props["sasl.mechanism"])

        val jaas = props.getValue("sasl.jaas.config")
        assertTrue(jaas.startsWith("org.apache.kafka.common.security.plain.PlainLoginModule"), jaas)
        assertTrue(jaas.contains("""username="checkout""""), jaas)
        assertTrue(jaas.contains("""password="checkout-secret""""), jaas)
        // Java's JAAS parser needs the trailing semicolon; without it the config is
        // rejected at client construction.
        assertTrue(jaas.endsWith(";"), jaas)
    }

    @Test
    fun `a scram mechanism selects the scram login module`() {
        val jaas = Config.saslProperties("SCRAM-SHA-512", "u", "p").getValue("sasl.jaas.config")
        assertTrue(jaas.startsWith("org.apache.kafka.common.security.scram.ScramLoginModule"), jaas)
        assertFalse(jaas.contains("PlainLoginModule"), jaas)
    }

    @Test
    fun `the security protocol can be overridden`() {
        val props = Config.saslProperties("PLAIN", "u", "p", protocol = "SASL_SSL")
        assertEquals("SASL_SSL", props["security.protocol"])
    }
}
