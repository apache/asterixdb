/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.hyracks.api.string;

import java.util.Random;

import org.apache.hyracks.util.string.UTF8StringUtil;
import org.junit.Assert;
import org.junit.Test;

/**
 * {@link UTF8StringUtil#compareTo(byte[], int, byte[], int)} skips the shared byte prefix before decoding; it must
 * return exactly what decoding every char from the start returns.
 */
public class UTF8StringCompareTest {
    // one char per encoded width: 1, 2 and 3 bytes, and a surrogate pair (two 3-byte chars). U+0000 is the one char
    // whose encoding (0xC0 0x80) does not sort where the char does.
    private static final String[] ALPHABET =
            { "\u0000", "0", "1", "9", "a", "z", "~", "é", "ÿ", "Ā", "߿", "ࠀ", "中", "￮", "😀", "😁", "𐀀" };

    @Test
    public void matchesCharByCharComparison() {
        Random random = new Random(20261018);
        for (int i = 0; i < 200_000; i++) {
            String prefix = randomString(random, random.nextInt(30));
            String a = prefix + randomString(random, random.nextInt(4));
            String b = random.nextInt(10) == 0 ? a : prefix + randomString(random, random.nextInt(4));
            byte[] ba = UTF8StringUtil.writeStringToBytes(a);
            byte[] bb = UTF8StringUtil.writeStringToBytes(b);
            Assert.assertEquals(a + " vs " + b, reference(ba, bb), UTF8StringUtil.compareTo(ba, 0, bb, 0));
            Assert.assertEquals(b + " vs " + a, reference(bb, ba), UTF8StringUtil.compareTo(bb, 0, ba, 0));
        }
    }

    // strings are normally compared in place in a frame, so neither starts at 0 nor ends at the end of its array
    @Test
    public void matchesCharByCharComparisonWithinSharedBuffer() {
        Random random = new Random(20261201);
        for (int i = 0; i < 200_000; i++) {
            String prefix = randomString(random, random.nextInt(30));
            String a = prefix + randomString(random, random.nextInt(4));
            String b = random.nextInt(10) == 0 ? a : prefix + randomString(random, random.nextInt(4));
            byte[] ba = UTF8StringUtil.writeStringToBytes(a);
            byte[] bb = UTF8StringUtil.writeStringToBytes(b);
            int sa = random.nextInt(8);
            int sb = sa + ba.length + random.nextInt(8);
            byte[] buffer = new byte[sb + bb.length + random.nextInt(8)];
            // fill the gaps with bytes that would change the result if the comparison strayed into them
            random.nextBytes(buffer);
            System.arraycopy(ba, 0, buffer, sa, ba.length);
            System.arraycopy(bb, 0, buffer, sb, bb.length);
            int la = UTF8StringUtil.getUTFLength(ba, 0);
            int lb = UTF8StringUtil.getUTFLength(bb, 0);
            int da = sa + UTF8StringUtil.getNumBytesToStoreLength(la);
            int db = sb + UTF8StringUtil.getNumBytesToStoreLength(lb);
            int expected = reference(ba, bb);
            Assert.assertEquals(a + " vs " + b, expected, UTF8StringUtil.compareTo(buffer, sa, buffer, sb));
            Assert.assertEquals(b + " vs " + a, -expected, UTF8StringUtil.compareTo(buffer, sb, buffer, sa));
            Assert.assertEquals(a + " vs " + b, expected, UTF8StringUtil.compareTo(buffer, da, la, buffer, db, lb));
            Assert.assertEquals(b + " vs " + a, -expected, UTF8StringUtil.compareTo(buffer, db, lb, buffer, da, la));
        }
    }

    // U+0000 is written as 0xC0 0x80, above every single-byte char, yet must still order as char 0
    @Test
    public void nulOrdersBelowEveryOtherChar() {
        for (String other : ALPHABET) {
            if (other.equals("\u0000")) {
                continue;
            }
            byte[] nul = UTF8StringUtil.writeStringToBytes("key\u0000");
            byte[] that = UTF8StringUtil.writeStringToBytes("key" + other);
            Assert.assertTrue(UTF8StringUtil.compareTo(nul, 0, that, 0) < 0);
            Assert.assertTrue(UTF8StringUtil.compareTo(that, 0, nul, 0) > 0);
        }
        byte[] nul = UTF8StringUtil.writeStringToBytes("key\u0000");
        byte[] shorter = UTF8StringUtil.writeStringToBytes("key");
        Assert.assertTrue(UTF8StringUtil.compareTo(nul, 0, shorter, 0) > 0);
        Assert.assertEquals(0, UTF8StringUtil.compareTo(nul, 0, nul.clone(), 0));
    }

    private static String randomString(Random random, int chars) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < chars; i++) {
            sb.append(ALPHABET[random.nextInt(ALPHABET.length)]);
        }
        return sb.toString();
    }

    // the comparison before the prefix skip: decode and compare every char from the start
    private static int reference(byte[] x, int xs, int xl, byte[] y, int ys, int yl) {
        int c1 = 0;
        int c2 = 0;
        while (c1 < xl && c2 < yl) {
            char ch1 = UTF8StringUtil.charAt(x, xs + c1);
            char ch2 = UTF8StringUtil.charAt(y, ys + c2);
            if (ch1 != ch2) {
                return ch1 - ch2;
            }
            c1 += UTF8StringUtil.charSize(x, xs + c1);
            c2 += UTF8StringUtil.charSize(y, ys + c2);
        }
        return xl - yl;
    }

    private static int reference(byte[] x, byte[] y) {
        int xl = UTF8StringUtil.getUTFLength(x, 0);
        int yl = UTF8StringUtil.getUTFLength(y, 0);
        return reference(x, UTF8StringUtil.getNumBytesToStoreLength(xl), xl, y,
                UTF8StringUtil.getNumBytesToStoreLength(yl), yl);
    }
}
