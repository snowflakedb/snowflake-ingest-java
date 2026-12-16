package net.snowflake.ingest.example;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.security.KeyPair;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import net.snowflake.ingest.connection.JWTManager;
import org.junit.Test;

public class IngestExampleHelperTest {
  @Test
  public void testGenerateKeyPairUses4096BitRsa() throws Exception {
    KeyPair keyPair = IngestExampleHelper.generateKeyPair();

    assertNotNull(keyPair);
    assertTrue(keyPair.getPublic() instanceof RSAPublicKey);
    assertTrue(keyPair.getPrivate() instanceof RSAPrivateKey);

    RSAPublicKey publicKey = (RSAPublicKey) keyPair.getPublic();
    RSAPrivateKey privateKey = (RSAPrivateKey) keyPair.getPrivate();
    assertEquals(4096, publicKey.getModulus().bitLength());
    assertEquals(4096, privateKey.getModulus().bitLength());

    String encodedPublicKey = IngestExampleHelper.getPublicKeyString(keyPair);
    assertNotNull(encodedPublicKey);
    assertFalse(encodedPublicKey.isEmpty());

    try (JWTManager jwtManager = new JWTManager("account", "user", keyPair, null)) {
      String token = jwtManager.getToken();
      assertNotNull(token);
      assertFalse(token.isEmpty());
    }
  }
}
