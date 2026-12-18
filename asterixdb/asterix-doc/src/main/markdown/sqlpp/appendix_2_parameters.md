<!--
 ! Licensed to the Apache Software Foundation (ASF) under one
 ! or more contributor license agreements.  See the NOTICE file
 ! distributed with this work for additional information
 ! regarding copyright ownership.  The ASF licenses this file
 ! to you under the Apache License, Version 2.0 (the
 ! "License"); you may not use this file except in compliance
 ! with the License.  You may obtain a copy of the License at
 !
 !   http://www.apache.org/licenses/LICENSE-2.0
 !
 ! Unless required by applicable law or agreed to in writing,
 ! software distributed under the License is distributed on an
 ! "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 ! KIND, either express or implied.  See the License for the
 ! specific language governing permissions and limitations
 ! under the License.
 !-->

The `SET` statement can be used to override some cluster-wide configuration parameters for a specific request:

##### SetStmnt
![](../images/diagrams/SetStmnt.png)

As parameter identifiers are qualified names (containing a '.') they have to be escaped using backticks (\`\`).
Note that changing query parameters will not affect query correctness but only impact performance
characteristics, such as response time and throughput.

## <a id="Parallelism_parameter">Parallelism Parameter</a>
The system can execute each request using multiple cores on multiple machines (a.k.a., partitioned parallelism)
in a cluster. A user can manually specify the maximum execution parallelism for a request to scale it up and down
using the following parameter:

*  **compiler.parallelism**: the maximum number of CPU cores can be used to process a query.
   There are three cases of the value *p* for compiler.parallelism:

     - *p* \< 0 or *p* \> the total number of cores in a cluster:  the system will use all available cores in the
       cluster;

     - *p* = 0 (the default):  the system will use the storage parallelism (the number of partitions of stored datasets)
       as the maximum parallelism for query processing;

     - all other cases:  the system will use the user-specified number as the maximum number of CPU cores to use for
       executing the query.

##### Example

    SET `compiler.parallelism` "16";

    SELECT c.name AS cname, o.orderno AS orderno
    FROM customers c JOIN orders o ON c.custid = o.custid;

## <a id="Memory_parameters">Memory Parameters</a>

In the system, each blocking runtime operator such as join, group-by and order-by
works within a fixed memory budget, and can gracefully spill to disks if
the memory budget is smaller than the amount of data they have to hold.
A user can manually configure the memory budget of those operators within a query.
The supported configurable memory parameters are:

*  **compiler.groupmemory**: the memory budget that each parallel group-by operator instance can use;
   32MB is the default budget.

*  **compiler.sortmemory**: the memory budget that each parallel sort operator instance can use;
   32MB is the default budget.

*  **compiler.joinmemory**: the memory budget that each parallel hash join operator instance can use;
   32MB is the default budget.

*  **compiler.windowmemory**: the memory budget that each parallel window aggregate operator instance can use;
   32MB is the default budget.

For each memory budget value, you can use a 64-bit integer value
with a 1024-based binary unit suffix (for example, B, KB, MB, GB).
If there is no user-provided suffix, "B" is the default suffix. See the following examples.

##### Example

    SET `compiler.groupmemory` "64MB";

    SELECT c.custid, COUNT(*)
    FROM customers c
    GROUP BY c.custid;

##### Example

    SET `compiler.sortmemory` "67108864";

    SELECT VALUE o
    FROM orders AS o
    ORDER BY ARRAY_LENGTH(o.items) DESC;

##### Example

    SET `compiler.joinmemory` "132000KB";

    SELECT c.name AS cname, o.ordeno AS orderno
    FROM customers c JOIN orders o ON c.custid = o.custid;

## <a id="Sketch_parameters">Sketch Parameters</a>

The approximate aggregate function `approx_count_distinct_theta` (and its array form,
`array_approx_count_distinct_theta`) builds a theta sketch in each parallel instance and merges them.
Two parameters control the sketch:

*  **compiler.sketch.theta.k**: the number of hashes a sketch keeps (K), a power of two from 16 to
   67108864; 2048 is the default. A value that is not a power of two is rejected. The result is exact up to K distinct values; beyond that it is an estimate with a
   relative standard error of about 1/sqrt(K): about 2.2% at the default K, and half that for four times the K.
   A larger K is more accurate and takes more memory and time.

*  **compiler.sketch.memory**: the most memory that one sketch may use in each parallel instance;
   32MB is the default budget. A sketch of K hashes needs up to 24 * K bytes,
   and a query whose K needs more than this fails.

Under a GROUP BY, each sketch is also a field of a group-by record, so a sketch of a large K must fit in the
group-by's memory as well: raise `compiler.groupmemory` with K. A record that does not fit there fails the
query with an error that names the group-by or sort memory, not the sketch.

##### Example

    SET `compiler.sketch.theta.k` "16384";
    SET `compiler.groupmemory` "64MB";

    SELECT o.custid, approx_count_distinct_theta(o.order_date) AS days
    FROM orders o
    GROUP BY o.custid;
