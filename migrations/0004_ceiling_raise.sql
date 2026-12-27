-- A raise of a ceiling until a time (31-huginn-build.md section 11). Both are null on a ceiling with none.
ALTER TABLE huginn_ceiling ADD COLUMN raised_credits INTEGER;
ALTER TABLE huginn_ceiling ADD COLUMN raised_until TEXT;
