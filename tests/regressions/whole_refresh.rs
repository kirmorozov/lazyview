use super::*;

#[test]
fn reg_whole_refresh_names_short_image_trigger() {
    scenario("reg_whole_refresh_short_image", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_whole_trigger",
            Kind::Incremental,
            "SELECT o.id, o.status, c.name FROM orders o JOIN customers c ON c.id = o.customer_id",
        )];
        let (db, mut eng) = setup(&ctx, "reg_whole_refresh_short_image", &[], &specs, &[]).await?;
        let mut c = db.conn().await?;
        exec(&mut c, "SET SESSION binlog_row_image=MINIMAL").await?;
        exec(&mut c, "UPDATE customers SET name = 'changed' WHERE id = 1").await?;
        let line = eng.wait_log_line("short-row-image on", t_catchup()).await?;
        ensure!(
            line.contains("whole-view refresh: reading the source again")
                && line.contains("view=r_whole_trigger")
                && line.contains("short-row-image")
                && line.contains("customers")
                && line.contains("alias c"),
            "the whole-refresh line does not name the triggering table and alias: {line}"
        );
        exec(&mut c, "SET SESSION binlog_row_image=FULL").await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "short-image trigger table change",
        )
        .await?;
        eng.stop().await
    });
}

#[test]
fn reg_whole_refresh_names_untraced_trigger() {
    scenario("reg_whole_refresh_untraced", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_whole_untraced",
            Kind::Incremental,
            "SELECT COUNT(*) FROM orders o CROSS JOIN customers c",
        )];
        let (db, mut eng) = setup(&ctx, "reg_whole_refresh_untraced", &[], &specs, &[]).await?;
        let mut c = db.conn().await?;
        exec(&mut c, "INSERT INTO customers VALUES (4, 'dee', NULL)").await?;
        let line = eng.wait_log_line("untraced-change on", t_catchup()).await?;
        ensure!(
            line.contains("whole-view refresh: reading the source again")
                && line.contains("view=r_whole_untraced")
                && line.contains("untraced-change")
                && line.contains("customers")
                && line.contains("alias c"),
            "the whole-refresh line does not name the untraced trigger: {line}"
        );
        verify(&ctx, &mut eng, &db, &specs, "untraced trigger table change").await?;
        eng.stop().await
    });
}
