    # -------------------------
    # STEP 9: Save — ATTRIB BEFORE SET + clear formats after SET
    # -------------------------
    os.makedirs(out_dir, exist_ok=True)
    os.makedirs(temp_dir, exist_ok=True)

    # Build ATTRIB: chars -> LENGTH=$n (char type + width)
    #               numerics -> LENGTH=8 (numeric type, no format)
    attrib_parts = []
    for c in FINAL_COLUMNS:
        if c not in dcid2.columns:
            continue
        if c in SAS_LENGTHS:
            attrib_parts.append(f"{c} LENGTH=${SAS_LENGTHS[c]}")
        else:
            attrib_parts.append(f"{c} LENGTH=8")
    attrib_stmt = "    ATTRIB\n        " + "\n        ".join(attrib_parts) + ";"

    try:
        import saspy
        sas = saspy.SASsession()
        sas.df2sd(dcid2.to_pandas(), work_ds)

        errors_found = False
        for lib, path in [("DCI", out_dir), ("TEMP", temp_dir)]:
            # ATTRIB before SET -> chars widen, order preserved
            # FORMAT _NUMERIC_; after SET -> strips any inherited numeric formats
            result = sas.submit(f"""
                LIBNAME {lib} '{path}';
                DATA {lib}.{sas_ds};
                    {attrib_stmt}
                    SET {work_ds};
                    FORMAT _NUMERIC_;
                RUN;
            """)
            log = str(result.get('LOG', ''))
            if "ERROR" in log.upper():
                print(f"⚠ LOG for {lib}.{sas_ds}:", log)
                errors_found = True
            else:
                print(f"✓ Saved: {lib}.{sas_ds}")

        if errors_found:
            raise SystemExit("❌ SAS save failed — see LOG above.")

        sas.endsas()
    except ImportError:
        print("⚠ saspy not available. No output written.")
    except Exception as e:
        print(f"⚠ Error saving SAS file: {e}")
