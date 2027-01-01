use super::*;

/// A whole-view route names the table whose change caused the refresh.
#[test]
fn reg_whole_refresh_names_trigger_table() {
    scenario("reg_whole_refresh_trigger", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_whole_trigger",
            Kind::Full,
            "SELECT o.id, c.name FROM orders o JOIN customers c",
        )];
        let (db, mut eng) = setup(&ctx, "reg_whole_refresh_trigger", &[], &specs, &[]).await?;
        let mut c = db.conn().await?;
        exec(&mut c, "UPDATE customers SET name = 'changed' WHERE id = 1").await?;
        let line = eng
            .wait_log_line("whole-view refresh: reading the source again", t_catchup())
            .await?;
        ensure!(
            line.contains("view=r_whole_trigger")
                && line.contains("customers")
                && line.contains("is not joined to the view's id by equalities"),
            "the whole-refresh line does not name the triggering table: {line}"
        );
        verify(&ctx, &mut eng, &db, &specs, "trigger table change").await?;
        eng.stop().await
    });
}
