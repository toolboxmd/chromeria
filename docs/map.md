# Chromeria map

The parts of Chromeria and how they connect. The Map tab colours each part from
GitHub: planned, working, broken or done. Live parts are existing capabilities
asserted by this map; the crystal in the part list marks Chromeria-tracked work.

Each part is declared once as `ID["Name"]`. The comment line `%% ID: refs` under it
names the part's Issues and pull requests; the first ref is the primary ref, which
decides planned, working or done. `%% ID: live` marks an existing capability in this
project; `%% ID: context` marks a part another project owns. Live, context and refs
are mutually exclusive. GitHub ignores these comment lines.

Change this map in the pull request that adds, splits, merges or removes a part.

```mermaid
flowchart TD
    subgraph T3["Live T3 base"]
        T3C["Clients and settings"]
        %% T3C: live
        T3S["Server and orchestration"]
        %% T3S: live
        T3P["Provider adapters"]
        %% T3P: live
        T3T["Projects, threads, turns and checkpoints"]
        %% T3T: live
        T3R["Remote environments and T3 Connect"]
        %% T3R: live
        T3M["MCP tools and scheduled tasks"]
        %% T3M: live
        T3C --> T3S --> T3P
        T3S --> T3T
        T3S --> T3R
        T3S --> T3M
    end

    PBI["Preview browser identity"]
    %% PBI: #1377 #1362 #460 PR #470 PR #527 #572 PR #585 PR #603 #614 #627
    T3C --> PBI
    BST["Settled thread browser cleanup"]
    %% BST: #601 #1506
    PBI --> BST
    PWS["Replayable page subscriptions"]
    %% PWS: #622
    PBI --> PWS --> T3M
    SHB["Human-like browsing and Site hold"]
    %% SHB: #993 #994 #995 #996 #997 #998 #1183 #1326 #1526 PR #1000 PR #1003
    PBI --> SHB

    BLM["Chrome login mirror"]
    %% BLM: #520 #541 PR #530 PR #545 #1549
    T3C --> BLM --> T3R
    BLM --> PBI
    PLI["Peer login import"]
    %% PLI: #522 #1361 PR #752
    BLM --> PLI

    VCF["Vault sign-in for agents"]
    %% VCF: #557 #772
    T3M --> VCF --> PBI
    PSS["Page values saved to private files"]
    %% PSS: #799
    T3M --> PSS --> PBI

    PZ["Prism routing"]
    %% PZ: #92 #625 #616 #579 #573 #568 #564 PR #556 #554 PR #408 PR #430 PR #479 PR #489 PR #512 PR #471 PR #476 PR #539 #515 #636 PR #637 #1001 PR #1002 PR #1012 #1020 #1029 #1043 #1045 PR #1102 #1090 PR #1139 #1300 #1258 #1363 #1390 #1417 #1439 #1536 #1533 #1556
    VT["Visible T3 threads"]
    %% VT: #10
    PM["Promachos bubbles and persona"]
    %% PM: #116 #400 PR #499 #532 #898 #902 #911 #946 #1339 #1415
    WG["Wight mode"]
    %% WG: #117
    BL["Bare launch and receipts"]
    %% BL: #289 PR #335 PR #467 PR #469 PR #480 #316 #320 PR #801 #1465
    TL["Opt-in thread tool allowlist"]
    %% TL: #552
    DR["Drafters in any project"]
    %% DR: #114 #429 PR #475
    SC["Spectrum council and free"]
    %% SC: #118 PR #494 PR #509 PR #508 #401 PR #514 #525 PR #529 #293 #515 #636 PR #637 #1061 PR #1065 #1374 #1619 #1621 #1622 #1623 #1624 #1625 #1637
    JT["Spectrum judged tests"]
    %% JT: #119
    OB["OpenBot: Bots, Channels, Computer"]
    %% OB: context
    UA["Upstream absorption"]
    %% UA: #1422 #633 #631 #620 #411 #166
    MI["Mobile identity"]
    %% MI: #205
    BR["Bounded event reads"]
    %% BR: #256
    TIW["Turn-item writes"]
    %% TIW: #425 PR #433
    RO["Run observers"]
    %% RO: #456 PR #457
    PU["Provider updates"]
    %% PU: #638
    AGH["Antigravity global hooks"]
    %% AGH: #1092
    RS["Resume after restart"]
    %% RS: #264 #255 PR #417
    SN["Child notices"]
    %% SN: #269 #341 #422 #866 #906 PR #431 PR #492 PR #488
    ST["Urgent interruption"]
    %% ST: #285 #298 PR #478 PR #495 PR #496 PR #493
    CK["Command keys"]
    %% CK: #232
    SP["Shown proof"]
    %% SP: #245
    TF["Test Server 6 flake"]
    %% TF: #259
    XM["Cross-machine control"]
    %% XM: #164 #302 #1440
    PGR["Remote return and onward delegation"]
    %% PGR: #380 #1395 #1408 #1412 #1440
    XM --> PGR
    RTL["Remote delegated task lifecycle"]
    %% RTL: #381 #1068 PR #392 PR #582 PR #641 PR #703 #1440 #1480
    PGR --> RTL
    DNC["Destination child discovery"]
    %% DNC: PR #546 #379 #386
    PGR --> DNC
    PAR["Peer attachments and request recovery"]
    %% PAR: #382 #1110 PR #563 #1440
    RTL --> PAR
    RPR["Remote descendant requests and notices"]
    %% RPR: #369 #379 #532 #587 PR #420 PR #539 PR #531 #1440
    RTL --> RPR
    PAR --> RPR
    RBD["Remote browser and device control"]
    %% RBD: #1304 #383 #592 #588 PR #421 PR #534 PR #596 PR #595 #1440
    PGR --> RBD
    RBD --> PLI
    PAR --> RBD
    DAA["Destination automations"]
    %% DAA: #384 PR #555 #586 #594 PR #642 #1440 PR #1443
    PGR --> DAA
    PAR --> DAA
    RPR --> DAA
    DSR["Destination secret requests"]
    %% DSR: #385 PR #599 #1440
    RPR --> DSR
    DAA --> DSR
    NR["Network routes"]
    %% NR: #292 #358 PR #498 PR #497
    EP["Execution purpose"]
    %% EP: #377 PR #388 #526 PR #581 PR #973 #1055 #1056 #1200 #1282
    PRN["Paired session renewal"]
    %% PRN: #323 #336 PR #477 PR #504 PR #473
    OAG["Outside-agent grants"]
    %% OAG: #553 PR #558
    WR["Agent web research"]
    %% WR: #423 PR #455 PR #535
    WRF["Zero-charge hosted fallback"]
    %% WRF: #444 PR #502
    WR --- WRF
    WRS["Locale and site search"]
    %% WRS: #445 PR #505
    WR --- WRS
    WRL["Existing session reads"]
    %% WRL: #446 PR #513
    WR --- WRL
    WRR["Headless page rendering"]
    %% WRR: #442
    WR --- WRR
    IWM["Issues grouped by whose move"]
    %% IWM: #1009 #1420
    IWF["Issues week flow and open total"]
    %% IWF: #1037 #1420

    T3P --- PZ
    T3T --- VT
    T3C --- PM
    T3S --- WG
    T3P --- BL
    T3M --- DR
    T3M --- SC
    T3M --- JT
    T3S --- UA
    T3C --- MI
    T3S --- BR
    T3S --- TIW
    T3S --- RO
    T3P --- PU
    T3P --- AGH
    T3T --- RS
    T3T --- SN
    T3T --- ST
    T3C --- CK
    T3S --- SP
    T3S --- TF
    T3R --- XM
    T3R --- NR
    T3R --- PRN
    T3M --- OAG
    T3M --- WR
    T3C --- IWM
    T3C --- IWF
    T3S --- EP
    EP --- DR
    EP --- XM

    PZ --> PM --> WG
    PZ --> DR --> VT --> XM
    NR --> XM
    PRN --> XM
    BL --> TL --> DR
    BL --> DR
    BL --> SC
    DR --> SC --> JT
    DR --> SN
    VT --> RS
    VT --> ST
    OB -.-> PM
    UA --> PZ
    MI --> UA
    CK --- SP
    TF -.-> SN
    BR --- PU
```

## Work that is not a part

| Work              | Why it is not a part                                                                                                                                                                                                                |
| ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| OpenBot mode      | Drawn as OB, a context part. toolboxmd/openbot#142 only records the direction, so it cannot be the primary ref: the tab would colour the mode done. Chromeria spike #7 closed as not planned, and no open issue owns the mode here. |
| v2 cutover (#177) | The landing umbrella. Promachos, Wight, Drafters, Spectrum and Prism cite their own issues.                                                                                                                                         |
