import { Placeholder, useUI } from '../ui';

export default function EvalLab(props) {
  const { t } = useUI();
  return <Placeholder title={t('评测与 A/B', 'Eval & A/B')} {...props} />;
}
