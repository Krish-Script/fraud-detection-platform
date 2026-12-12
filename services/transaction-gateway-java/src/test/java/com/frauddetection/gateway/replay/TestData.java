// services\transaction-gateway-java\src\test\java\com\frauddetection\gateway\replay\TestData.java
package com.frauddetection.gateway.replay;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/** CSV fixtures shaped like the raw Kaggle files (extra columns included on purpose). */
final class TestData {
    static final String TX_HEADER = "TransactionID,isFraud,TransactionDT,TransactionAmt,ProductCD,card1,card2,card3,card4,card5,card6,addr1,addr2";
    static final String ID_HEADER = "TransactionID,id_01,DeviceInfo";

    private TestData() {}

    /** columns: id, dt, amt, card1, card2, card3, card4, card5, addr1, addr2 (strings, "" = missing). */
    static String tx(String id, String dt, String amt, String card1, String card2, String card3, String card4,
                     String card5, String addr1, String addr2) {
        return String.join(",", id, "0", dt, amt, "W", card1, card2, card3, card4, card5, "debit", addr1, addr2);
    }

    static String ok(String id, String dt) {
        return tx(id, dt, "68.5", "13926", "111.0", "150.0", "visa", "226.0", "315.0", "87.0");
    }

    static Path write(Path dir, String name, String header, List<String> lines) throws IOException {
        Path p = dir.resolve(name);
        Files.writeString(p, header + "\n" + String.join("\n", lines) + "\n");
        return p;
    }
}
